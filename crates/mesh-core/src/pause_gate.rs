use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use mesh_platform::write_private_atomic;
use mesh_store::{MeshStore, PausePersistOutcome, PauseState};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Notify;
use uuid::Uuid;

pub const PAUSE_TOTAL_DEADLINE: Duration = Duration::from_millis(2000);
pub const PAUSE_PERSIST_BUDGET: Duration = Duration::from_millis(500);
pub const SHUTDOWN_TOTAL_DEADLINE: Duration = Duration::from_millis(3000);
pub const SHUTDOWN_DRAIN_BUDGET: Duration = Duration::from_millis(1500);
pub const SHUTDOWN_STORE_BUDGET: Duration = Duration::from_millis(500);

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum GateError {
    #[error("daemon is shutting down")]
    DaemonShuttingDown,
    #[error("mesh is globally paused")]
    MeshPaused,
    #[error("pause epoch mismatch or persistence degraded (fail-closed)")]
    EpochMismatchOrDegraded,
    #[error("runtime state file mismatch")]
    RuntimeStateFileMismatch,
    #[error("resume superseded by a newer pause epoch")]
    SupersededByNewerPause,
    #[error("persistence failed during resume: {0}")]
    ResumePersistFailed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermitPhase {
    PreHost,
    InHost,
    DisconnectedUnconfirmed,
}

#[derive(Debug, Clone)]
struct PermitEntry {
    msg_id: String,
    connection_id: Option<String>,
    phase: PermitPhase,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermitGrant {
    pub permit_id: String,
    pub pause_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeStateFile {
    pub paused: bool,
    pub pause_epoch: u64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PauseReport {
    pub paused: bool,
    pub pause_epoch: u64,
    pub persisted: bool,
    pub persistence_degraded: bool,
    pub elapsed_ms: u64,
    pub committed_cannot_revoke: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownReport {
    pub elapsed_ms: u64,
    pub committed_cannot_revoke: Vec<String>,
    pub store_flushed_cleanly: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateSnapshot {
    pub paused: bool,
    pub shutting_down: bool,
    pub pause_epoch: u64,
    pub persisted_epoch: u64,
    pub persistence_degraded: bool,
    pub active_pre_host: usize,
    pub active_in_host: usize,
}

impl GateSnapshot {
    /// Fail-Closed effective pause predicate (R-02): true whenever paused, persistence-degraded,
    /// or memory epoch is ahead of persisted epoch!
    pub fn is_effectively_paused(self) -> bool {
        self.paused || self.persistence_degraded || self.persisted_epoch != self.pause_epoch
    }
}

struct GateState {
    paused: bool,
    shutting_down: bool,
    pause_epoch: u64,
    pending_resume_epoch: u64,
    persisted_epoch: u64,
    persistence_degraded: bool,
    active_permits: HashMap<String, PermitEntry>,
}

struct FileWriteReq {
    paused: bool,
    epoch: u64,
    now_ms: i64,
    reply: mpsc::SyncSender<bool>,
}

/// Lock-hygiene PauseGate:
/// - `std::sync::Mutex<GateState>` is ONLY ever held for microsecond in-memory updates,
///   NEVER across network, SQLite, filesystem, or host I/O (P0-03).
/// - `runtime-state.json` writes run exclusively on a dedicated monotonic single-writer thread
///   with ZERO mutex held across disk I/O!
#[derive(Clone)]
pub struct PauseGate {
    state: Arc<Mutex<GateState>>,
    notify: Arc<Notify>,
    file_tx: mpsc::Sender<FileWriteReq>,
    runtime_state_path: PathBuf,
}

impl PauseGate {
    pub fn new(initial: PauseState, data_dir: &Path, now_ms: i64) -> Result<Self, std::io::Error> {
        let runtime_state_path = data_dir.join("runtime-state.json");
        let file_state = RuntimeStateFile {
            paused: initial.paused,
            pause_epoch: initial.pause_epoch,
            updated_at_ms: now_ms,
        };
        let bytes = serde_json::to_vec(&file_state).unwrap_or_default();
        if let Err(e) = write_private_atomic(&runtime_state_path, &bytes) {
            return Err(std::io::Error::other(e.to_string()));
        }

        // Dedicated monotonic writer thread for `runtime-state.json` (zero lock held across disk I/O!).
        let (file_tx, file_rx) = mpsc::channel::<FileWriteReq>();
        let writer_path = runtime_state_path.clone();
        let mut last_written_epoch = initial.pause_epoch;
        std::thread::Builder::new()
            .name("mesh-runtime-state-writer".into())
            .spawn(move || {
                while let Ok(req) = file_rx.recv() {
                    if req.epoch < last_written_epoch {
                        let _ = req.reply.send(false);
                        continue;
                    }
                    let fs = RuntimeStateFile {
                        paused: req.paused,
                        pause_epoch: req.epoch,
                        updated_at_ms: req.now_ms,
                    };
                    let ok = serde_json::to_vec(&fs)
                        .ok()
                        .and_then(|b| write_private_atomic(&writer_path, &b).ok())
                        .is_some();
                    if ok {
                        last_written_epoch = req.epoch;
                    }
                    let _ = req.reply.send(ok);
                }
            })
            .map_err(|e| std::io::Error::other(e.to_string()))?;

        Ok(Self {
            state: Arc::new(Mutex::new(GateState {
                paused: initial.paused,
                shutting_down: false,
                pause_epoch: initial.pause_epoch,
                pending_resume_epoch: initial.pause_epoch,
                persisted_epoch: initial.pause_epoch,
                persistence_degraded: false,
                active_permits: HashMap::new(),
            })),
            notify: Arc::new(Notify::new()),
            file_tx,
            runtime_state_path,
        })
    }

    pub fn runtime_state_path(&self) -> &Path {
        &self.runtime_state_path
    }

    /// Verifies that `permit_id` is currently active and bound specifically to `msg_id` (P1-1).
    pub fn validate_permit_for_msg(&self, permit_id: &str, msg_id: &str) -> bool {
        let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.active_permits
            .get(permit_id)
            .is_some_and(|entry| entry.msg_id == msg_id)
    }

    pub fn snapshot(&self) -> GateSnapshot {
        let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let active_pre_host = g
            .active_permits
            .values()
            .filter(|p| p.phase == PermitPhase::PreHost)
            .count();
        let active_in_host = g
            .active_permits
            .values()
            .filter(|p| p.phase == PermitPhase::InHost)
            .count();
        GateSnapshot {
            paused: g.paused,
            shutting_down: g.shutting_down,
            pause_epoch: g.pause_epoch,
            persisted_epoch: g.persisted_epoch,
            persistence_degraded: g.persistence_degraded,
            active_pre_host,
            active_in_host,
        }
    }

    pub fn read_runtime_state_file(&self) -> Result<RuntimeStateFile, GateError> {
        read_runtime_state_file_path(&self.runtime_state_path)
    }

    /// Submits a monotonic write to the dedicated `runtime-state.json` writer thread,
    /// bounded strictly by `deadline` with ZERO mutex held across disk I/O (P0-03).
    async fn write_runtime_state_monotonic_bounded(
        &self,
        paused: bool,
        epoch: u64,
        now_ms: i64,
        deadline: Instant,
    ) -> bool {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return false;
        }
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self
            .file_tx
            .send(FileWriteReq {
                paused,
                epoch,
                now_ms,
                reply: reply_tx,
            })
            .is_err()
        {
            return false;
        }
        let tokio_deadline = tokio::time::Instant::from_std(deadline);
        let waiter = tokio::task::spawn_blocking(move || {
            reply_rx.recv_timeout(rem).unwrap_or(false)
        });
        matches!(tokio::time::timeout_at(tokio_deadline, waiter).await, Ok(Ok(true)))
    }

    /// Synchronous permit acquisition for blocking mailbox callers (`InboxEngine::claim_and_dispatch_next`).
    pub fn acquire_dispatch_permit(
        &self,
        msg_id: impl Into<String>,
        connection_id: Option<String>,
        expected_epoch: Option<u64>,
    ) -> Result<PermitGrant, GateError> {
        let file_state = self.read_runtime_state_file()?;
        self.finish_acquire_permit(file_state, msg_id.into(), connection_id, expected_epoch)
    }

    /// Async permit acquisition for Tokio callers: offloads `runtime-state.json` read onto
    /// `spawn_blocking` so runtime worker threads NEVER perform blocking filesystem I/O (P0-03).
    pub async fn acquire_dispatch_permit_async(
        &self,
        msg_id: impl Into<String>,
        connection_id: Option<String>,
        expected_epoch: Option<u64>,
    ) -> Result<PermitGrant, GateError> {
        let path = self.runtime_state_path.clone();
        let file_state = tokio::task::spawn_blocking(move || read_runtime_state_file_path(&path))
            .await
            .map_err(|_| GateError::RuntimeStateFileMismatch)??;
        self.finish_acquire_permit(file_state, msg_id.into(), connection_id, expected_epoch)
    }

    fn finish_acquire_permit(
        &self,
        file_state: RuntimeStateFile,
        msg_id: String,
        connection_id: Option<String>,
        expected_epoch: Option<u64>,
    ) -> Result<PermitGrant, GateError> {
        if file_state.paused {
            return Err(GateError::MeshPaused);
        }
        let permit_id = Uuid::new_v4().hyphenated().to_string();
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if g.shutting_down {
            return Err(GateError::DaemonShuttingDown);
        }
        if g.paused {
            return Err(GateError::MeshPaused);
        }
        if g.persistence_degraded || g.persisted_epoch != g.pause_epoch {
            return Err(GateError::EpochMismatchOrDegraded);
        }
        if file_state.pause_epoch != g.pause_epoch {
            return Err(GateError::RuntimeStateFileMismatch);
        }
        if let Some(exp) = expected_epoch {
            if exp != g.pause_epoch {
                return Err(GateError::EpochMismatchOrDegraded);
            }
        }
        let epoch = g.pause_epoch;
        g.active_permits.insert(
            permit_id.clone(),
            PermitEntry {
                msg_id,
                connection_id,
                phase: PermitPhase::PreHost,
            },
        );
        Ok(PermitGrant {
            permit_id,
            pause_epoch: epoch,
        })
    }

    /// Transitions a permit from `PreHost` -> `InHost` right before calling the host API.
    pub fn report_dispatch_entered(&self, permit_id: &str) -> bool {
        let mut changed = false;
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = g.active_permits.get_mut(permit_id) {
                if entry.phase == PermitPhase::PreHost {
                    entry.phase = PermitPhase::InHost;
                    changed = true;
                }
            }
        }
        if changed {
            self.notify.notify_waiters();
        }
        changed
    }

    /// Releases a permit after host completion or pre-host refusal.
    pub fn report_dispatch_result(&self, permit_id: &str) -> bool {
        let removed = {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.active_permits.remove(permit_id).is_some()
        };
        if removed {
            self.notify.notify_waiters();
        }
        removed
    }

    /// Marks any permits tied to a dropped plugin IPC connection as `DisconnectedUnconfirmed`.
    pub fn disconnect_connection_permits(&self, connection_id: &str) -> usize {
        let mut count = 0;
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for entry in g.active_permits.values_mut() {
                if entry.connection_id.as_deref() == Some(connection_id) {
                    entry.phase = PermitPhase::DisconnectedUnconfirmed;
                    count += 1;
                }
            }
        }
        if count > 0 {
            self.notify.notify_waiters();
        }
        count
    }

    fn spawn_pause_persistence_retry(&self, store: MeshStore, target_epoch: u64, now_ms: i64) {
        let bg_gate = self.clone();
        tokio::spawn(async move {
            let mut backoff_ms = 250u64;
            loop {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                let snap = bg_gate.snapshot();
                if snap.shutting_down
                    || !snap.persistence_degraded
                    || snap.pause_epoch != target_epoch
                {
                    break;
                }
                let st = store.clone();
                let db_try = tokio::time::timeout(
                    Duration::from_millis(500),
                    tokio::task::spawn_blocking(move || {
                        let out = st.persist_pause_state_cancellable(
                            true,
                            target_epoch,
                            now_ms,
                            Duration::from_millis(500),
                        );
                        match out {
                            PausePersistOutcome::Persisted => true,
                            // P1-11: On StaleEpoch, explicitly verify DB actually holds paused=true at >= target_epoch!
                            PausePersistOutcome::StaleEpoch => st
                                .get_pause_state()
                                .map(|ps| ps.paused && ps.pause_epoch >= target_epoch)
                                .unwrap_or(false),
                            _ => false,
                        }
                    }),
                )
                .await;

                if matches!(db_try, Ok(Ok(true))) {
                    let ok = bg_gate
                        .write_runtime_state_monotonic_bounded(
                            true,
                            target_epoch,
                            now_ms,
                            Instant::now() + Duration::from_millis(300),
                        )
                        .await;
                    if ok {
                        let mut g = bg_gate.state.lock().unwrap_or_else(|e| e.into_inner());
                        if g.pause_epoch == target_epoch {
                            g.persisted_epoch = target_epoch;
                            g.persistence_degraded = false;
                        }
                        break;
                    }
                }
                backoff_ms = (backoff_ms * 2).min(1000);
            }
        });
    }

    /// Bounded global pause sharing ONE absolute deadline `t0 + 2000ms` across high-priority
    /// DB persistence (`<= 500ms`), monotonic off-worker file sync, and `PreHost` permit draining.
    /// Fail-Closed: memory pause NEVER rolls back even if DB or disk persistence times out!
    pub async fn pause(&self, store: &MeshStore, now_ms: i64) -> PauseReport {
        self.pause_with_budgets(store, now_ms, PAUSE_TOTAL_DEADLINE, PAUSE_PERSIST_BUDGET)
            .await
    }

    pub async fn pause_with_budgets(
        &self,
        store: &MeshStore,
        now_ms: i64,
        total_deadline_dur: Duration,
        persist_cap: Duration,
    ) -> PauseReport {
        let t0 = Instant::now();
        let deadline = t0 + total_deadline_dur;
        let persist_deadline = (t0 + persist_cap).min(deadline);

        // Step 1 (microseconds): immediately flip memory pause AND live store AtomicBool
        // atomically INSIDE the microsecond lock (R-02: zero window for queued transactions)!
        let target_epoch = {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.paused = true;
            store.set_live_memory_paused(true);
            let next = g
                .pause_epoch
                .max(g.pending_resume_epoch)
                .saturating_add(1);
            g.pause_epoch = next;
            g.pending_resume_epoch = next;
            next
        };

        // Step 2 (bounded <= persist_deadline): parallel high-priority SQLite persist + file sync
        // so a DB timeout NEVER skips writing `runtime-state.json`!
        let db_budget = persist_deadline.saturating_duration_since(Instant::now());
        let store_clone = store.clone();
        let db_fut = async move {
            if db_budget.is_zero() {
                false
            } else {
                matches!(
                    tokio::time::timeout_at(
                        tokio::time::Instant::from_std(persist_deadline),
                        tokio::task::spawn_blocking(move || {
                            store_clone.persist_pause_state_cancellable(
                                true,
                                target_epoch,
                                now_ms,
                                db_budget,
                            )
                        }),
                    )
                    .await,
                    Ok(Ok(PausePersistOutcome::Persisted))
                )
            }
        };
        let file_fut = self.write_runtime_state_monotonic_bounded(
            true,
            target_epoch,
            now_ms,
            persist_deadline,
        );
        let (db_ok, file_ok) = tokio::join!(db_fut, file_fut);

        let persisted = db_ok && file_ok;
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if persisted && g.pause_epoch == target_epoch {
                g.persisted_epoch = target_epoch;
                g.persistence_degraded = false;
            } else if g.pause_epoch == target_epoch {
                g.persistence_degraded = true;
            }
        }

        if !persisted {
            self.spawn_pause_persistence_retry(store.clone(), target_epoch, now_ms);
        }

        // Step 3 (remaining time up to shared deadline): drain `PreHost` permits via Notify.
        let tokio_deadline = tokio::time::Instant::from_std(deadline);
        loop {
            let notified = self.notify.notified();
            let pre_host_left = {
                let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
                g.active_permits
                    .values()
                    .filter(|p| p.phase == PermitPhase::PreHost)
                    .count()
            };
            if pre_host_left == 0 || Instant::now() >= deadline {
                break;
            }
            if tokio::time::timeout_at(tokio_deadline, notified)
                .await
                .is_err()
            {
                break;
            }
        }

        let committed_cannot_revoke: Vec<String> = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.active_permits
                .values()
                .map(|p| p.msg_id.clone())
                .collect()
        };

        PauseReport {
            paused: true,
            pause_epoch: target_epoch,
            persisted,
            persistence_degraded: !persisted,
            elapsed_ms: t0.elapsed().as_millis() as u64,
            committed_cannot_revoke,
        }
    }

    /// Resumes messaging ONLY after SQLite (`WHERE pause_epoch < resume_epoch`, cancellable on timeout - R-01)
    /// and `runtime-state.json` both persist cleanly AND no concurrent `pause()` superseded `resume_epoch`!
    pub async fn resume(&self, store: &MeshStore, now_ms: i64) -> Result<u64, GateError> {
        let (base_epoch, resume_epoch) = {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if g.shutting_down {
                return Err(GateError::DaemonShuttingDown);
            }
            let base = g.pause_epoch;
            let next = g
                .pause_epoch
                .max(g.pending_resume_epoch)
                .saturating_add(1);
            g.pending_resume_epoch = next;
            (base, next)
        };

        let persist_deadline = Instant::now() + PAUSE_PERSIST_BUDGET;
        let store_clone = store.clone();
        let db_outcome = match tokio::time::timeout_at(
            tokio::time::Instant::from_std(persist_deadline),
            tokio::task::spawn_blocking(move || {
                store_clone.persist_pause_state_cancellable(
                    false,
                    resume_epoch,
                    now_ms,
                    PAUSE_PERSIST_BUDGET,
                )
            }),
        )
        .await
        {
            Ok(Ok(out)) => out,
            _ => PausePersistOutcome::TimedOutWhileExecuting,
        };

        match db_outcome {
            PausePersistOutcome::Persisted => {}
            PausePersistOutcome::StaleEpoch => {
                return Err(GateError::SupersededByNewerPause);
            }
            PausePersistOutcome::TimedOutNotExecuted => {
                // Guaranteed NOT executed by SQLite writer -> safe immediate error return!
                return Err(GateError::ResumePersistFailed(
                    "timeout_before_db_write".into(),
                ));
            }
            PausePersistOutcome::TimedOutWhileExecuting | PausePersistOutcome::Failed => {
                // R-01 Fail-Closed recovery: immediately attempt synchronous bounded re-pause at a
                // strictly higher epoch BEFORE returning error, plus background retry if still degraded!
                self.reassert_fail_closed_pause(store, now_ms).await;
                return Err(GateError::ResumePersistFailed(
                    "timeout_reasserted_pause".into(),
                ));
            }
        }

        // Check BEFORE touching runtime-state.json whether a concurrent pause superseded us!
        {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if g.shutting_down {
                return Err(GateError::DaemonShuttingDown);
            }
            if g.pause_epoch != base_epoch {
                return Err(GateError::SupersededByNewerPause);
            }
        }

        let file_ok = self
            .write_runtime_state_monotonic_bounded(false, resume_epoch, now_ms, persist_deadline)
            .await;
        if !file_ok {
            // R-01: DB committed `paused=0` at `resume_epoch` but file sync failed -> immediately re-assert pause!
            self.reassert_fail_closed_pause(store, now_ms).await;
            return Err(GateError::ResumePersistFailed(
                "runtime-state.json write failed; pause reasserted".into(),
            ));
        }

        // Final microsecond CAS commit: NEVER clear `paused` if a newer pause advanced `pause_epoch`!
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if g.shutting_down {
            return Err(GateError::DaemonShuttingDown);
        }
        if g.pause_epoch != base_epoch {
            return Err(GateError::SupersededByNewerPause);
        }
        g.paused = false;
        g.pause_epoch = resume_epoch;
        g.persisted_epoch = resume_epoch;
        g.persistence_degraded = false;
        store.set_live_memory_paused(false);
        Ok(resume_epoch)
    }

    async fn reassert_fail_closed_pause(&self, store: &MeshStore, now_ms: i64) {
        let reassert_epoch = {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.paused = true;
            store.set_live_memory_paused(true);
            let next = g
                .pause_epoch
                .max(g.pending_resume_epoch)
                .saturating_add(1);
            g.pause_epoch = next;
            g.pending_resume_epoch = next;
            g.persistence_degraded = true;
            next
        };

        // Immediate parallel bounded DB + file persistence so DB timeout NEVER skips file sync (R-01)!
        let imm_deadline = Instant::now() + Duration::from_millis(250);
        let st = store.clone();
        let db_fut = async move {
            matches!(
                tokio::time::timeout_at(
                    tokio::time::Instant::from_std(imm_deadline),
                    tokio::task::spawn_blocking(move || {
                        st.persist_pause_state_cancellable(
                            true,
                            reassert_epoch,
                            now_ms,
                            Duration::from_millis(250),
                        )
                    }),
                )
                .await,
                Ok(Ok(PausePersistOutcome::Persisted))
            )
        };
        let file_fut = self.write_runtime_state_monotonic_bounded(
            true,
            reassert_epoch,
            now_ms,
            imm_deadline,
        );
        let (db_ok, file_ok) = tokio::join!(db_fut, file_fut);
        if db_ok && file_ok {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if g.pause_epoch == reassert_epoch {
                g.persisted_epoch = reassert_epoch;
                g.persistence_degraded = false;
            }
        } else {
            self.spawn_pause_persistence_retry(store.clone(), reassert_epoch, now_ms);
        }
    }

    /// Bounded graceful shutdown sharing absolute deadline `t0 + 3000ms`
    /// (`<= 1500ms` PreHost drain + `<= 500ms` SQLite bounded shutdown).
    pub async fn begin_shutdown(&self, store: &MeshStore) -> ShutdownReport {
        self.begin_shutdown_with_budgets(
            store,
            SHUTDOWN_TOTAL_DEADLINE,
            SHUTDOWN_DRAIN_BUDGET,
            SHUTDOWN_STORE_BUDGET,
        )
        .await
    }

    pub async fn begin_shutdown_with_budgets(
        &self,
        store: &MeshStore,
        total_deadline_dur: Duration,
        drain_cap: Duration,
        store_cap: Duration,
    ) -> ShutdownReport {
        let t0 = Instant::now();
        let total_deadline = t0 + total_deadline_dur;

        // t0 + 0ms: immediately reject all new deliveries & permits.
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.shutting_down = true;
        }

        // Budget segment 1: wait up to drain_cap for PreHost permits.
        let drain_deadline = (t0 + drain_cap).min(total_deadline);
        let tokio_drain_deadline = tokio::time::Instant::from_std(drain_deadline);
        loop {
            let notified = self.notify.notified();
            let pre_host_left = {
                let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
                g.active_permits
                    .values()
                    .filter(|p| p.phase == PermitPhase::PreHost)
                    .count()
            };
            if pre_host_left == 0 || Instant::now() >= drain_deadline {
                break;
            }
            if tokio::time::timeout_at(tokio_drain_deadline, notified)
                .await
                .is_err()
            {
                break;
            }
        }

        let committed_cannot_revoke: Vec<String> = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.active_permits
                .values()
                .map(|p| p.msg_id.clone())
                .collect()
        };

        // Budget segment 2: If a pause is currently degraded, make one final bounded high-priority
        // persist attempt BEFORE closing SQLite so restart never loads stale `paused=0` (R-01)!
        let final_snap = self.snapshot();
        if final_snap.paused && final_snap.persistence_degraded {
            let flush_budget = (store_cap / 2)
                .min(total_deadline.saturating_duration_since(Instant::now()));
            if !flush_budget.is_zero() {
                let st_flush = store.clone();
                let ep = final_snap.pause_epoch;
                let now_ms = crate::inbox::now_epoch_ms();
                let _ = tokio::time::timeout(
                    flush_budget,
                    tokio::task::spawn_blocking(move || {
                        st_flush.persist_pause_state_cancellable(true, ep, now_ms, flush_budget)
                    }),
                )
                .await;
            }
        }

        // Bounded SQLite writer shutdown.
        let store_budget = store_cap.min(total_deadline.saturating_duration_since(Instant::now()));
        let st = store.clone();
        let store_flushed_cleanly = if store_budget.is_zero() {
            false
        } else {
            matches!(
                tokio::time::timeout(
                    store_budget,
                    tokio::task::spawn_blocking(move || st.shutdown_bounded(store_budget)),
                )
                .await,
                Ok(Ok(true))
            )
        };

        ShutdownReport {
            elapsed_ms: t0.elapsed().as_millis() as u64,
            committed_cannot_revoke,
            store_flushed_cleanly,
        }
    }
}

fn read_runtime_state_file_path(path: &Path) -> Result<RuntimeStateFile, GateError> {
    let raw = std::fs::read_to_string(path).map_err(|_| GateError::RuntimeStateFileMismatch)?;
    serde_json::from_str(&raw).map_err(|_| GateError::RuntimeStateFileMismatch)
}
