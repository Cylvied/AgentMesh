#[cfg(any(target_os = "macos", target_os = "windows"))]
mod menu_builder;

#[cfg(target_os = "macos")]
mod macos;

#[cfg(all(unix, not(target_os = "macos")))]
mod unix;

#[cfg(target_os = "windows")]
mod windows;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};

use crate::tray_model::{TrayAction, TraySnapshot};

pub type ShutdownDoneSignal = Arc<(Mutex<bool>, Condvar)>;

static SHUTDOWN_STARTED: AtomicBool = AtomicBool::new(false);

pub fn new_shutdown_done_signal() -> ShutdownDoneSignal {
    Arc::new((Mutex::new(false), Condvar::new()))
}

pub fn mark_shutdown_done(sig: &ShutdownDoneSignal) {
    let (lock, cvar) = &**sig;
    let mut done = lock.lock().unwrap_or_else(|e| e.into_inner());
    *done = true;
    cvar.notify_all();
}

/// Waits bounded (<= `max_wait`) for background `PauseGate::begin_shutdown` to complete.
#[allow(dead_code)]
pub fn wait_bounded_shutdown_done(sig: &ShutdownDoneSignal, max_wait: Duration) {
    let (lock, cvar) = &**sig;
    let deadline = Instant::now() + max_wait;
    let mut done = lock.lock().unwrap_or_else(|e| e.into_inner());
    while !*done {
        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        if rem.is_zero() {
            break;
        }
        let (guard, timeout_res) = cvar
            .wait_timeout(done, rem)
            .unwrap_or_else(|e| e.into_inner());
        done = guard;
        if timeout_res.timed_out() {
            break;
        }
    }
}

/// Latches graceful shutdown and launches the absolute 3000ms exit watchdog (§2.3).
pub fn trigger_bounded_shutdown(shutdown_tx: &watch::Sender<bool>) {
    if SHUTDOWN_STARTED
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
    {
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(3000));
            std::process::exit(0);
        });
    }
    let _ = shutdown_tx.send(true);
}

/// Async signal waiter catching both SIGINT/Ctrl+C and Unix SIGTERM (e.g. launchd/systemd stop).
pub async fn await_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Headless signal waiter used by `agent-mesh daemon` on all platforms and Linux remote containers.
pub fn wait_for_shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build signal wait runtime");
    rt.block_on(async move {
        await_termination_signal().await;
        trigger_bounded_shutdown(&shutdown_tx);
    });
}

/// Runs the main-thread event loop (§2.3):
/// - `with_tray == false` (`agent-mesh daemon`): headless signal wait on all OSes.
/// - `with_tray == true` (`agent-mesh run`): native `tray-icon` + `muda` on macOS & Windows;
///   headless signal wait on Linux.
pub fn run_main_thread_loop(
    with_tray: bool,
    initial_snapshot: TraySnapshot,
    snapshot_rx: watch::Receiver<TraySnapshot>,
    action_tx: mpsc::UnboundedSender<TrayAction>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_done: ShutdownDoneSignal,
) {
    if !with_tray {
        wait_for_shutdown_signal(shutdown_tx);
        return;
    }

    #[cfg(target_os = "macos")]
    {
        macos::run_macos_tray_loop(
            initial_snapshot,
            snapshot_rx,
            action_tx,
            shutdown_tx,
            shutdown_done,
        );
    }

    #[cfg(target_os = "windows")]
    {
        windows::run_windows_tray_loop(
            initial_snapshot,
            snapshot_rx,
            action_tx,
            shutdown_tx,
            shutdown_done,
        );
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = shutdown_done;
        unix::run_linux_headless_loop(initial_snapshot, snapshot_rx, action_tx, shutdown_tx);
    }
}
