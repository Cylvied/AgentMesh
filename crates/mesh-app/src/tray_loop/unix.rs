use tokio::sync::{mpsc, watch};

use crate::tray_model::{TrayAction, TraySnapshot};

/// Linux/headless Unix main-thread loop (used on Linux Remote CI/devbox where GTK tray is not required).
pub fn run_linux_headless_loop(
    _initial_snapshot: TraySnapshot,
    _snapshot_rx: watch::Receiver<TraySnapshot>,
    _action_tx: mpsc::UnboundedSender<TrayAction>,
    shutdown_tx: watch::Sender<bool>,
) {
    super::wait_for_shutdown_signal(shutdown_tx);
}
