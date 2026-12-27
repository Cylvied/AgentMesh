use std::cell::RefCell;
use std::ffi::OsStr;
use std::os::windows::ffi::OsStrExt;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use muda::MenuEvent;
use tokio::sync::{mpsc, watch};
use tray_icon::{TrayIcon, TrayIconBuilder};
use windows_sys::Win32::Foundation::{HWND, LPARAM, LRESULT, WPARAM};
use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
use windows_sys::Win32::UI::WindowsAndMessaging::{
    CreateWindowExW, DefWindowProcW, DestroyWindow, DispatchMessageW, GetMessageW, PostMessageW,
    PostQuitMessage, RegisterClassExW, RegisterWindowMessageW, TranslateMessage, MSG, WM_APP,
    WM_DESTROY, WM_ENDSESSION, WM_QUERYENDSESSION, WNDCLASSEXW, WS_OVERLAPPEDWINDOW,
};

use super::menu_builder::{build_muda_menu, build_tray_icon_graphic};
use super::{trigger_bounded_shutdown, wait_bounded_shutdown_done, ShutdownDoneSignal};
use crate::tray_model::{TrayAction, TraySnapshot};

const WM_APP_TRAY_UPDATE: u32 = WM_APP + 1;
const WM_APP_QUIT: u32 = WM_APP + 2;

static TASKBAR_CREATED_MSG: AtomicU32 = AtomicU32::new(0);
static LATEST_SNAPSHOT: OnceLock<Arc<Mutex<TraySnapshot>>> = OnceLock::new();
static SHUTDOWN_SENDER: OnceLock<watch::Sender<bool>> = OnceLock::new();
static WIN_PROJECTS: OnceLock<mesh_core::project::ProjectPort> = OnceLock::new();
static SHUTDOWN_DONE: OnceLock<ShutdownDoneSignal> = OnceLock::new();

thread_local! {
    static WIN_TRAY_ICON: RefCell<Option<TrayIcon>> = const { RefCell::new(None) };
    static WIN_LAST_APPLIED: RefCell<Option<TraySnapshot>> = const { RefCell::new(None) };
}

fn to_wide(s: &str) -> Vec<u16> {
    OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn create_or_rebuild_win_tray(snap: &TraySnapshot) -> bool {
    // Drop previous tray icon cleanly before rebuilding (e.g. after Explorer restart).
    WIN_TRAY_ICON.with(|slot| {
        *slot.borrow_mut() = None;
    });
    let menu = build_muda_menu(snap);
    let mut builder = TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip(snap.tooltip());
    if let Some(icon) = build_tray_icon_graphic(snap, false) {
        builder = builder.with_icon(icon);
    }
    match builder.build() {
        Ok(tray) => {
            WIN_TRAY_ICON.with(|slot| {
                *slot.borrow_mut() = Some(tray);
            });
            WIN_LAST_APPLIED.with(|last| {
                *last.borrow_mut() = Some(snap.clone());
            });
            true
        }
        Err(_) => {
            eprintln!("Windows TrayIcon creation failed.");
            false
        }
    }
}

fn apply_win_tray_snapshot(snap: &TraySnapshot) {
    let prev = WIN_LAST_APPLIED.with(|last| last.borrow().clone());
    if prev.as_ref() == Some(snap) {
        return;
    }
    WIN_TRAY_ICON.with(|slot| {
        if let Some(ref tray) = *slot.borrow() {
            let new_tooltip = snap.tooltip();
            if prev.as_ref().map(TraySnapshot::tooltip).as_deref() != Some(new_tooltip.as_str()) {
                let _ = tray.set_tooltip(Some(new_tooltip));
            }
            if prev.as_ref().map(TraySnapshot::icon_state_key) != Some(snap.icon_state_key()) {
                if let Some(icon) = build_tray_icon_graphic(snap, false) {
                    let _ = tray.set_icon(Some(icon));
                }
            }
            let menu = build_muda_menu(snap);
            tray.set_menu(Some(Box::new(menu)));
        }
    });
    WIN_LAST_APPLIED.with(|last| {
        *last.borrow_mut() = Some(snap.clone());
    });
}

fn destroy_win_tray() {
    WIN_LAST_APPLIED.with(|last| {
        *last.borrow_mut() = None;
    });
    WIN_TRAY_ICON.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

unsafe extern "system" fn tray_wnd_proc(
    hwnd: HWND,
    msg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    let taskbar_msg = TASKBAR_CREATED_MSG.load(Ordering::SeqCst);
    if taskbar_msg != 0 && msg == taskbar_msg {
        if let Some(snap_lock) = LATEST_SNAPSHOT.get() {
            let snap = snap_lock.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if !create_or_rebuild_win_tray(&snap) {
                if let Some(port) = WIN_PROJECTS.get() {
                    port.tray_ready(false);
                }
                if snap.project_only {
                    PostMessageW(hwnd, WM_APP_QUIT, 0, 0);
                }
            }
        }
        return 0;
    }

    match msg {
        WM_APP_TRAY_UPDATE => {
            if let Some(snap_lock) = LATEST_SNAPSHOT.get() {
                let snap = snap_lock.lock().unwrap_or_else(|e| e.into_inner()).clone();
                apply_win_tray_snapshot(&snap);
            }
            0
        }
        WM_APP_QUIT => {
            if let Some(tx) = SHUTDOWN_SENDER.get() {
                trigger_bounded_shutdown(tx);
            }
            destroy_win_tray();
            PostQuitMessage(0);
            0
        }
        WM_QUERYENDSESSION => 1,
        WM_ENDSESSION => {
            if wparam != 0 {
                if let Some(tx) = SHUTDOWN_SENDER.get() {
                    trigger_bounded_shutdown(tx);
                }
                // P1-5: Wait bounded (<= 2.5s) for PauseGate::begin_shutdown drain before Windows terminates process!
                if let Some(done_sig) = SHUTDOWN_DONE.get() {
                    wait_bounded_shutdown_done(done_sig, Duration::from_millis(2500));
                }
                destroy_win_tray();
                PostQuitMessage(0);
            }
            0
        }
        WM_DESTROY => {
            destroy_win_tray();
            PostQuitMessage(0);
            0
        }
        _ => DefWindowProcW(hwnd, msg, wparam, lparam),
    }
}

/// Windows main-thread event loop (§2.3):
/// - Creates a real hidden top-level HWND (NEVER `HWND_MESSAGE`) so it receives broadcasts.
/// - Listens for `TaskbarCreated` to automatically recreate the tray icon after Explorer restart.
/// - Listens for `WM_QUERYENDSESSION`/`WM_ENDSESSION` for bounded `<= 3s` shutdown.
/// - Receives immutable `TraySnapshot` updates via `PostMessageW` (zero main-thread blocking).
pub fn run_windows_tray_loop(
    initial_snapshot: TraySnapshot,
    mut snapshot_rx: watch::Receiver<TraySnapshot>,
    action_tx: mpsc::UnboundedSender<TrayAction>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_done: ShutdownDoneSignal,
    projects: Option<mesh_core::project::ProjectPort>,
) {
    let snap_arc = Arc::new(Mutex::new(initial_snapshot.clone()));
    let _ = LATEST_SNAPSHOT.set(Arc::clone(&snap_arc));
    let _ = SHUTDOWN_SENDER.set(shutdown_tx.clone());
    let _ = SHUTDOWN_DONE.set(shutdown_done);

    let taskbar_wide = to_wide("TaskbarCreated");
    let taskbar_msg = unsafe { RegisterWindowMessageW(taskbar_wide.as_ptr()) };
    TASKBAR_CREATED_MSG.store(taskbar_msg, Ordering::SeqCst);

    let class_name = to_wide("AgentMeshTrayTopLevelWindow");
    let window_title = to_wide("AgentMesh");
    let hinstance = unsafe { GetModuleHandleW(ptr::null()) };

    let wc = WNDCLASSEXW {
        cbSize: std::mem::size_of::<WNDCLASSEXW>() as u32,
        lpfnWndProc: Some(tray_wnd_proc),
        hInstance: hinstance,
        lpszClassName: class_name.as_ptr(),
        ..Default::default()
    };
    unsafe {
        RegisterClassExW(&wc);
    }

    // Real hidden top-level window (parent = null, NOT HWND_MESSAGE, never ShowWindow'd).
    let hwnd = unsafe {
        CreateWindowExW(
            0,
            class_name.as_ptr(),
            window_title.as_ptr(),
            WS_OVERLAPPEDWINDOW,
            0,
            0,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            hinstance,
            ptr::null(),
        )
    };
    if hwnd.is_null() {
        eprintln!("Windows tray window unavailable.");
        if let Some(port) = &projects {
            port.tray_ready(false);
        }
        if initial_snapshot.project_only {
            trigger_bounded_shutdown(&shutdown_tx);
            return;
        }
        super::wait_for_shutdown_signal(shutdown_tx);
        return;
    }

    let created = create_or_rebuild_win_tray(&initial_snapshot);
    if let Some(port) = &projects {
        let _ = WIN_PROJECTS.set(port.clone());
    }

    let hwnd_raw = hwnd as usize;
    let exiting = Arc::new(AtomicBool::new(false));

    // Forward native muda menu clicks to background Tokio; wake main thread on Quit.
    let menu_action_tx = action_tx.clone();
    let menu_exiting = Arc::clone(&exiting);
    MenuEvent::set_event_handler(Some(move |event: MenuEvent| {
        if let Some(token) = event.id().as_ref().strip_prefix("project:") {
            if let Some(port) = projects.as_ref() {
                port.click(token);
            }
            return;
        }
        if let Some(action) = TrayAction::from_menu_id(event.id().as_ref()) {
            let is_quit = matches!(action, TrayAction::Quit);
            let _ = menu_action_tx.send(action);
            if is_quit && !menu_exiting.load(Ordering::SeqCst) {
                unsafe {
                    PostMessageW(hwnd_raw as HWND, WM_APP_QUIT, 0, 0);
                }
            }
        }
    }));

    // Bridge snapshot updates via `PostMessageW(hwnd, WM_APP_TRAY_UPDATE, 0, 0)`.
    let bridge_exiting = Arc::clone(&exiting);
    let mut bridge_shutdown = shutdown_tx.subscribe();
    let bridge = std::thread::Builder::new()
        .name("mesh-win-tray-bridge".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build win tray bridge runtime");
            rt.block_on(async move {
                loop {
                    tokio::select! {
                        _ = bridge_shutdown.changed() => break,
                        res = snapshot_rx.changed() => {
                            if res.is_err() || bridge_exiting.load(Ordering::SeqCst) {
                                break;
                            }
                            let snap = snapshot_rx.borrow_and_update().clone();
                            if snap.project_only && WIN_PROJECTS.get().is_some_and(|p| p.failed()) {
                                unsafe {
                                    PostMessageW(hwnd_raw as HWND, WM_APP_QUIT, 0, 0);
                                }
                                break;
                            }
                            *snap_arc.lock().unwrap_or_else(|e| e.into_inner()) = snap;
                            unsafe {
                                PostMessageW(hwnd_raw as HWND, WM_APP_TRAY_UPDATE, 0, 0);
                            }
                        }
                    }
                }
            });
        });
    if let Some(port) = WIN_PROJECTS.get() {
        let ready = created && bridge.is_ok();
        port.tray_ready(ready);
        if !ready && initial_snapshot.project_only {
            trigger_bounded_shutdown(&shutdown_tx);
            destroy_win_tray();
            unsafe { DestroyWindow(hwnd); }
            return;
        }
    }

    // Forward Ctrl+C console signal cleanly to the Win32 message loop.
    let sig_exiting = Arc::clone(&exiting);
    std::thread::Builder::new()
        .name("mesh-win-sigint".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build win sigint runtime");
            rt.block_on(async move {
                if tokio::signal::ctrl_c().await.is_ok() && !sig_exiting.load(Ordering::SeqCst) {
                    unsafe {
                        PostMessageW(hwnd_raw as HWND, WM_APP_QUIT, 0, 0);
                    }
                }
            });
        })
        .ok();

    // Standard Win32 main-thread message loop.
    let mut msg = MSG::default();
    unsafe {
        while GetMessageW(&mut msg, ptr::null_mut(), 0, 0) > 0 {
            TranslateMessage(&msg);
            DispatchMessageW(&msg);
        }
        exiting.store(true, Ordering::SeqCst);
        destroy_win_tray();
        DestroyWindow(hwnd);
    }
    trigger_bounded_shutdown(&shutdown_tx);
}
