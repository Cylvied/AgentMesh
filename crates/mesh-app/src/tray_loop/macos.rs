use std::cell::{Cell, RefCell};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dispatch2::DispatchQueue;
use muda::MenuEvent;
use objc2::rc::Retained;
use objc2::runtime::{AnyObject, NSObject, NSObjectProtocol, ProtocolObject};
use objc2::{define_class, msg_send, sel, DefinedClass, MainThreadMarker, MainThreadOnly};
use objc2_app_kit::{
    NSApplication, NSApplicationActivationPolicy, NSApplicationDelegate,
    NSApplicationTerminateReply, NSEvent, NSEventModifierFlags, NSEventType,
    NSMenuDidBeginTrackingNotification, NSMenuDidEndTrackingNotification,
};
use objc2_core_foundation::CGPoint;
use objc2_foundation::{NSNotification, NSNotificationCenter, NSRunLoop};
use tokio::sync::{mpsc, watch};
use tray_icon::{TrayIcon, TrayIconBuilder};

use super::menu_builder::{build_muda_menu, build_tray_icon_graphic};
use super::{
    await_termination_signal, trigger_bounded_shutdown, wait_bounded_shutdown_done,
    ShutdownDoneSignal,
};
use crate::tray_model::{TrayAction, TraySnapshot};

thread_local! {
    static MAC_TRAY_ICON: RefCell<Option<TrayIcon>> = const { RefCell::new(None) };
    static MAC_MENU_OPEN: Cell<bool> = const { Cell::new(false) };
    static MAC_PENDING_SNAPSHOT: RefCell<Option<TraySnapshot>> = const { RefCell::new(None) };
    static MAC_LAST_APPLIED: RefCell<Option<TraySnapshot>> = const { RefCell::new(None) };
}

fn is_in_event_tracking_mode() -> bool {
    NSRunLoop::currentRunLoop()
        .currentMode()
        .is_some_and(|mode| mode.to_string() == "NSEventTrackingRunLoopMode")
}

fn create_or_replace_mac_tray(snap: &TraySnapshot) -> bool {
    let menu = build_muda_menu(snap);
    let mut builder = TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip(snap.tooltip());
    if snap.project_only {
        builder = builder.with_title(if snap.read_only_mirror {
            "副本"
        } else {
            "项目"
        });
    }
    if let Some(icon) = build_tray_icon_graphic(snap, true) {
        builder = builder.with_icon_templated(icon);
    }
    match builder.build() {
        Ok(tray) => {
            MAC_TRAY_ICON.with(|slot| {
                *slot.borrow_mut() = Some(tray);
            });
            MAC_LAST_APPLIED.with(|last| {
                *last.borrow_mut() = Some(snap.clone());
            });
            true
        }
        Err(_) => {
            eprintln!("macOS TrayIcon creation failed.");
            false
        }
    }
}

/// Applies a `TraySnapshot` to the macOS status item strictly OUTSIDE `NSMenu` tracking.
/// Mutating `set_menu` / `set_title` / `set_icon` while `NSMenu` is open drops the active
/// `muda::Menu` and dismisses the dropdown under the user's cursor; any update arriving while
/// open is queued into `MAC_PENDING_SNAPSHOT` and flushed right after `NSMenuDidEndTrackingNotification`.
fn apply_mac_tray_snapshot(snap: &TraySnapshot) {
    if MAC_MENU_OPEN.with(Cell::get) || is_in_event_tracking_mode() {
        MAC_PENDING_SNAPSHOT.with(|pending| {
            *pending.borrow_mut() = Some(snap.clone());
        });
        return;
    }

    let prev = MAC_LAST_APPLIED.with(|last| last.borrow().clone());
    if prev.as_ref() == Some(snap) {
        return;
    }

    MAC_TRAY_ICON.with(|slot| {
        if let Some(ref tray) = *slot.borrow() {
            let new_tooltip = snap.tooltip();
            if prev.as_ref().map(TraySnapshot::tooltip).as_deref() != Some(new_tooltip.as_str()) {
                let _ = tray.set_tooltip(Some(new_tooltip));
            }

            if prev.as_ref().map(TraySnapshot::icon_state_key) != Some(snap.icon_state_key()) {
                if let Some(icon) = build_tray_icon_graphic(snap, true) {
                    let _ = tray.set_icon_templated(Some(icon));
                }
            }

            let menu = build_muda_menu(snap);
            tray.set_menu(Some(Box::new(menu)));
        }
    });

    MAC_LAST_APPLIED.with(|last| {
        *last.borrow_mut() = Some(snap.clone());
    });
}

fn flush_pending_mac_tray_snapshot() {
    if MAC_MENU_OPEN.with(Cell::get) || is_in_event_tracking_mode() {
        return;
    }
    let next = MAC_PENDING_SNAPSHOT.with(|pending| pending.borrow_mut().take());
    if let Some(snap) = next {
        apply_mac_tray_snapshot(&snap);
    }
}

fn destroy_mac_tray() {
    MAC_MENU_OPEN.with(|open| open.set(false));
    MAC_PENDING_SNAPSHOT.with(|pending| *pending.borrow_mut() = None);
    MAC_LAST_APPLIED.with(|last| *last.borrow_mut() = None);
    MAC_TRAY_ICON.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

struct DelegateIvars {
    projects: Option<mesh_core::project::ProjectPort>,
    latest_snapshot: Arc<Mutex<TraySnapshot>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_done: ShutdownDoneSignal,
}

define_class!(
    #[unsafe(super(NSObject))]
    #[thread_kind = MainThreadOnly]
    #[ivars = DelegateIvars]
    struct AgentMeshAppDelegate;

    unsafe impl NSObjectProtocol for AgentMeshAppDelegate {}

    impl AgentMeshAppDelegate {
        #[unsafe(method(handleMenuDidBeginTracking:))]
        fn handle_menu_did_begin_tracking(&self, _notification: &NSNotification) {
            MAC_MENU_OPEN.with(|open| open.set(true));
        }

        #[unsafe(method(handleMenuDidEndTracking:))]
        fn handle_menu_did_end_tracking(&self, _notification: &NSNotification) {
            MAC_MENU_OPEN.with(|open| open.set(false));
            DispatchQueue::main().exec_async(|| {
                flush_pending_mac_tray_snapshot();
            });
        }
    }

    unsafe impl NSApplicationDelegate for AgentMeshAppDelegate {
        /// §2.3 macOS contract: create `TrayIcon` ONLY AFTER the main-thread NSApplication
        /// run loop has launched (`applicationDidFinishLaunching`).
        #[unsafe(method(applicationDidFinishLaunching:))]
        fn application_did_finish_launching(&self, _notification: &NSNotification) {
            let center = NSNotificationCenter::defaultCenter();
            let observer: &AnyObject = self;
            unsafe {
                center.addObserver_selector_name_object(
                    observer,
                    sel!(handleMenuDidBeginTracking:),
                    Some(NSMenuDidBeginTrackingNotification),
                    None,
                );
                center.addObserver_selector_name_object(
                    observer,
                    sel!(handleMenuDidEndTracking:),
                    Some(NSMenuDidEndTrackingNotification),
                    None,
                );
            }

            let snap = self
                .ivars()
                .latest_snapshot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let created = create_or_replace_mac_tray(&snap);
            if let Some(port) = &self.ivars().projects {
                port.tray_ready(created);
            }
            if !created && snap.project_only {
                stop_cocoa_run_loop_on_main(self.ivars().shutdown_tx.clone());
            }
        }

        #[unsafe(method(applicationShouldTerminate:))]
        fn application_should_terminate(
            &self,
            _sender: &NSApplication,
        ) -> NSApplicationTerminateReply {
            let center = NSNotificationCenter::defaultCenter();
            let observer: &AnyObject = self;
            unsafe {
                center.removeObserver(observer);
            }
            trigger_bounded_shutdown(&self.ivars().shutdown_tx);
            // P1-5: Wait bounded (<= 2.5s) for PauseGate::begin_shutdown drain before AppKit exits!
            wait_bounded_shutdown_done(&self.ivars().shutdown_done, Duration::from_millis(2500));
            destroy_mac_tray();
            NSApplicationTerminateReply::TerminateNow
        }
    }
);

impl AgentMeshAppDelegate {
    fn new(
        mtm: MainThreadMarker,
        latest_snapshot: Arc<Mutex<TraySnapshot>>,
        shutdown_tx: watch::Sender<bool>,
        shutdown_done: ShutdownDoneSignal,
        projects: Option<mesh_core::project::ProjectPort>,
    ) -> Retained<Self> {
        let this = Self::alloc(mtm).set_ivars(DelegateIvars {
            projects,
            latest_snapshot,
            shutdown_tx,
            shutdown_done,
        });
        unsafe { msg_send![super(this), init] }
    }
}

fn stop_cocoa_run_loop_on_main(shutdown_tx: watch::Sender<bool>) {
    trigger_bounded_shutdown(&shutdown_tx);
    DispatchQueue::main().exec_async(move || {
        destroy_mac_tray();
        if let Some(mtm) = MainThreadMarker::new() {
            let app = NSApplication::sharedApplication(mtm);
            app.stop(None);
            // Post a synthetic ApplicationDefined event so `app.run()` exits immediately
            // on SIGINT/Ctrl+C without waiting for mouse/keyboard input!
            if let Some(ev) = NSEvent::otherEventWithType_location_modifierFlags_timestamp_windowNumber_context_subtype_data1_data2(
                NSEventType::ApplicationDefined,
                CGPoint::new(0.0, 0.0),
                NSEventModifierFlags::empty(),
                0.0,
                0,
                None,
                0,
                0,
                0,
            ) {
                app.postEvent_atStart(&ev, true);
            }
        }
    });
}

/// macOS main-thread Cocoa run loop (§2.3):
/// - Sets `NSApplicationActivationPolicy::Accessory` (zero Dock icon).
/// - Creates `TrayIcon` inside `applicationDidFinishLaunching`.
/// - Defers all tray/menu updates while `NSMenu` tracking is active.
pub fn run_macos_tray_loop(
    initial_snapshot: TraySnapshot,
    mut snapshot_rx: watch::Receiver<TraySnapshot>,
    action_tx: mpsc::UnboundedSender<TrayAction>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_done: ShutdownDoneSignal,
    projects: Option<mesh_core::project::ProjectPort>,
) {
    let Some(mtm) = MainThreadMarker::new() else {
        if let Some(port) = &projects {
            port.tray_ready(false);
        }
        if initial_snapshot.project_only {
            trigger_bounded_shutdown(&shutdown_tx);
            return;
        }
        super::wait_for_shutdown_signal(shutdown_tx);
        return;
    };

    let latest = Arc::new(Mutex::new(initial_snapshot));
    let app = NSApplication::sharedApplication(mtm);
    app.setActivationPolicy(NSApplicationActivationPolicy::Accessory);

    let delegate = AgentMeshAppDelegate::new(
        mtm,
        Arc::clone(&latest),
        shutdown_tx.clone(),
        shutdown_done,
        projects.clone(),
    );
    let delegate_proto = ProtocolObject::from_ref(&*delegate);
    app.setDelegate(Some(delegate_proto));

    // Forward native menu clicks to background Tokio without blocking main thread.
    let menu_action_tx = action_tx.clone();
    let menu_shutdown_tx = shutdown_tx.clone();
    let bridge_exit = shutdown_tx.clone();
    let bridge_projects = projects.clone();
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
            if is_quit {
                stop_cocoa_run_loop_on_main(menu_shutdown_tx.clone());
            }
        }
    }));

    // Bridge snapshot updates from Tokio onto GCD main queue (`dispatch_async_f`).
    let bridge_latest = Arc::clone(&latest);
    let mut bridge_shutdown = shutdown_tx.subscribe();
    let bridge = std::thread::Builder::new()
        .name("mesh-macos-tray-bridge".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build macos tray bridge runtime");
            rt.block_on(async move {
                loop {
                    tokio::select! {
                        _ = bridge_shutdown.changed() => break,
                        res = snapshot_rx.changed() => {
                            if res.is_err() {
                                break;
                            }
                            let snap = snapshot_rx.borrow_and_update().clone();
                            if snap.project_only && bridge_projects.as_ref().is_some_and(|p| p.failed()) {
                                stop_cocoa_run_loop_on_main(bridge_exit.clone());
                                break;
                            }
                            *bridge_latest.lock().unwrap_or_else(|e| e.into_inner()) = snap.clone();
                            DispatchQueue::main().exec_async(move || {
                                apply_mac_tray_snapshot(&snap);
                            });
                        }
                    }
                }
            });
        });
    if bridge.is_err() {
        if let Some(port) = &delegate.ivars().projects {
            port.tray_ready(false);
        }
        if latest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .project_only
        {
            trigger_bounded_shutdown(&shutdown_tx);
            return;
        }
    }

    // Forward Ctrl+C / SIGINT AND SIGTERM (launchd stop) cleanly to main Cocoa run loop.
    let sig_shutdown_tx = shutdown_tx.clone();
    std::thread::Builder::new()
        .name("mesh-macos-signal".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build macos signal runtime");
            rt.block_on(async move {
                await_termination_signal().await;
                stop_cocoa_run_loop_on_main(sig_shutdown_tx);
            });
        })
        .ok();

    app.run();
    let center = NSNotificationCenter::defaultCenter();
    let observer: &AnyObject = &delegate;
    unsafe {
        center.removeObserver(observer);
    }
    destroy_mac_tray();
    trigger_bounded_shutdown(&shutdown_tx);
}
