pub mod external_ro;
mod schema;

pub use external_ro::{
    open_external_readonly, read_antigravity_summaries_ro, read_codex_threads_ro,
    AntigravityDbSnapshot, AntigravitySummaryRow, CodexThreadRow, CodexThreadsSnapshot,
};

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use mesh_protocol::{
    Address, MessageState, OpType, PickupReply, PickupState, Receipt, NONCE_TTL_MS,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use thiserror::Error;
use uuid::Uuid;

pub const SESSION_RATE_PER_MIN: i64 = 12;
pub const SESSION_RATE_PER_HOUR: i64 = 30;
pub const HOST_RATE_PER_HOUR: i64 = 60;
pub const RECEIPT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const PICKUP_TTL_MS: i64 = 60 * 60 * 1000;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("bundled SQLite version {found} is older than required {min}")]
    SqliteVersionTooOld { found: String, min: String },
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("store actor channel closed")]
    ActorClosed,
    #[error("control persistence timed out")]
    PersistenceTimedOut,
    #[error("stale pause epoch rejected")]
    StalePauseEpoch,
    #[error("mesh is paused")]
    MeshPaused,
    #[error("new outbound submission disabled")]
    NewOutboundDisabled,
    #[error("replay detected for nonce")]
    ReplayDetected,
    #[error("idempotency conflict: same key used with different payload")]
    IdempotencyConflict,
    #[error("reply authorization failed: {0}")]
    ReplyAuthorizationFailed(String),
    #[error("unauthorized status or pickup access")]
    UnauthorizedAccess,
    #[error("hop budget exhausted")]
    HopBudgetExhausted,
    #[error("ambiguous active chain budget for session; human turn required to start a new chain")]
    ChainAmbiguous,
    #[error("rate limit exceeded: {0}")]
    RateLimitExceeded(&'static str),
    #[error("record not found")]
    NotFound,
    #[error("invalid state transition: {0}")]
    InvalidTransition(String),
    #[error("protocol parse error: {0}")]
    Protocol(#[from] mesh_protocol::ProtocolError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PauseState {
    pub paused: bool,
    pub pause_epoch: u64,
}

#[derive(Debug, Clone)]
pub struct OutboundBeginRequest {
    pub msg_id: String,
    pub op_type: OpType,
    pub caller: Address,
    pub to: Option<Address>,
    pub to_host: String,
    pub reply_to: Option<String>,
    pub idempotency_key: Option<String>,
    pub fingerprint: String,
    pub max_hops: u32,
    pub requested_grant: Option<u32>,
    pub proven_human_turn: bool,
    /// Authoritative in-memory Fail-Closed pause flag (guards degraded pause when DB persist lagged).
    pub memory_paused: bool,
    pub now_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone)]
pub enum OutboundBeginOutcome {
    Started {
        msg_id: String,
        thread_chain_id: String,
        budget_grant: u32,
        to_address: Address,
    },
    IdempotentHit(Receipt),
}

#[derive(Debug, Clone)]
pub struct InboundDeliverRequest {
    pub authenticated_from_host: String,
    pub nonce: String,
    pub msg_id: String,
    pub thread_chain_id: String,
    pub reply_to: Option<String>,
    pub from: Address,
    pub to: Address,
    pub budget_grant: u32,
    pub idempotency_key: Option<String>,
    pub fingerprint: String,
    /// Authoritative in-memory Fail-Closed pause flag (guards degraded pause when DB persist lagged).
    pub memory_paused: bool,
    pub now_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct InboundStartRequest {
    pub authenticated_from_host: String,
    pub nonce: String,
    pub msg_id: String,
    pub thread_chain_id: String,
    pub from: Address,
    pub target_host: String,
    pub budget_grant: u32,
    pub idempotency_key: Option<String>,
    pub fingerprint: String,
    /// Authoritative in-memory Fail-Closed pause flag (guards degraded pause when DB persist lagged).
    pub memory_paused: bool,
    pub now_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone)]
pub enum InboundBeginOutcome {
    AcceptedNew { msg_id: String },
    IdempotentHit(Receipt),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupRecoveryReport {
    pub outbound_in_flight_to_uncertain: usize,
    pub inbound_received_to_refused: usize,
    pub inbound_dispatching_to_uncertain: usize,
    pub pending_starts_retired: usize,
    pub pending_starts_frozen: usize,
}

/// Outcome of a cancellable bounded persistence attempt (eliminates R-01 queued-write race).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PausePersistOutcome {
    Persisted,
    StaleEpoch,
    /// Cancelled BEFORE SQLite executed the write (guaranteed NOT committed).
    TimedOutNotExecuted,
    /// Timeout fired while SQLite was already executing the write (may have committed).
    TimedOutWhileExecuting,
    Failed,
}

const OP_PENDING: u8 = 0;
const OP_EXECUTING: u8 = 1;
const OP_CANCELLED: u8 = 2;

type DbTask = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

struct DualQueue {
    high_priority: VecDeque<DbTask>,
    normal: VecDeque<DbTask>,
    closed: bool,
    injected_delay: Option<Duration>,
}

/// Single-writer SQLite WAL store actor with dual-priority command queue and live
/// in-memory pause signal checked INSIDE each transaction (R-02).
#[derive(Clone)]
pub struct MeshStore {
    queue: Arc<(Mutex<DualQueue>, Condvar)>,
    live_paused: Arc<AtomicBool>,
    _handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl MeshStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let conn = Connection::open(path)?;
        schema::configure_and_migrate(&conn)?;
        let init_paused = read_pause_state(&conn)?.paused;
        Ok(Self::spawn_actor(conn, init_paused))
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        schema::configure_and_migrate(&conn)?;
        let init_paused = read_pause_state(&conn)?.paused;
        Ok(Self::spawn_actor(conn, init_paused))
    }

    /// Updates the live in-memory pause flag checked INSIDE every SQLite write transaction (R-02).
    pub fn set_live_memory_paused(&self, paused: bool) {
        self.live_paused.store(paused, Ordering::SeqCst);
    }

    fn spawn_actor(mut conn: Connection, init_paused: bool) -> Self {
        let queue = Arc::new((
            Mutex::new(DualQueue {
                high_priority: VecDeque::new(),
                normal: VecDeque::new(),
                closed: false,
                injected_delay: None,
            }),
            Condvar::new(),
        ));
        let worker_queue = Arc::clone(&queue);
        let handle = std::thread::Builder::new()
            .name("mesh-store-writer".into())
            .spawn(move || {
                loop {
                    let (task, delay) = {
                        let (lock, cvar) = &*worker_queue;
                        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                        while guard.high_priority.is_empty()
                            && guard.normal.is_empty()
                            && !guard.closed
                        {
                            guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
                        }
                        let delay = guard.injected_delay.take();
                        let task = guard
                            .high_priority
                            .pop_front()
                            .or_else(|| guard.normal.pop_front());
                        match task {
                            Some(t) => (t, delay),
                            None => break,
                        }
                    };
                    if let Some(d) = delay {
                        std::thread::sleep(d);
                    }
                    task(&mut conn);
                }
                let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
            })
            .expect("spawn mesh-store-writer");

        Self {
            queue,
            live_paused: Arc::new(AtomicBool::new(init_paused)),
            _handle: Arc::new(Mutex::new(Some(handle))),
        }
    }

    /// Injects an artificial delay before the next DB task (for bounded pause/shutdown fault tests).
    pub fn inject_next_op_delay(&self, delay: Duration) {
        let (lock, _) = &*self.queue;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        guard.injected_delay = Some(delay);
    }

    fn exec<T, F>(&self, high_priority: bool, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    {
        let (tx, rx) = mpsc::sync_channel(1);
        self.enqueue(
            high_priority,
            Box::new(move |conn| {
                let _ = tx.send(f(conn));
            }),
        )?;
        rx.recv().map_err(|_| StoreError::ActorClosed)?
    }

    fn enqueue(&self, high_priority: bool, task: DbTask) -> Result<(), StoreError> {
        let (lock, cvar) = &*self.queue;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        if guard.closed {
            return Err(StoreError::ActorClosed);
        }
        if high_priority {
            guard.high_priority.push_back(task);
        } else {
            guard.normal.push_back(task);
        }
        cvar.notify_one();
        Ok(())
    }

    /// Graceful bounded shutdown of the single-writer thread.
    pub fn shutdown_bounded(&self, timeout: Duration) -> bool {
        {
            let (lock, cvar) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
            cvar.notify_all();
        }
        let handle = self
            ._handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(h) = handle {
            let (tx, rx) = mpsc::sync_channel(1);
            std::thread::spawn(move || {
                let _ = h.join();
                let _ = tx.send(());
            });
            rx.recv_timeout(timeout).is_ok()
        } else {
            true
        }
    }

    pub fn get_pause_state(&self) -> Result<PauseState, StoreError> {
        self.exec(true, |conn| read_pause_state(conn))
    }

    /// High-priority bounded pause persistence with atomic pre-execution cancellation (R-01):
    /// - Monotonically guards `WHERE pause_epoch < ?2` so stale writes can NEVER revert newer epochs.
    /// - Uses a 3-state atomic token (`PENDING`/`EXECUTING`/`CANCELLED`) so a timed-out queued write
    ///   (such as a failed `resume`) is skipped by the writer thread instead of committing later!
    pub fn persist_pause_state_cancellable(
        &self,
        paused: bool,
        pause_epoch: u64,
        now_ms: i64,
        timeout: Duration,
    ) -> PausePersistOutcome {
        let token = Arc::new(AtomicU8::new(OP_PENDING));
        let worker_token = Arc::clone(&token);
        let (tx, rx) = mpsc::sync_channel(1);
        let enq = self.enqueue(
            true,
            Box::new(move |conn| {
                if worker_token
                    .compare_exchange(
                        OP_PENDING,
                        OP_EXECUTING,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_err()
                {
                    let _ = tx.send(PausePersistOutcome::TimedOutNotExecuted);
                    return;
                }
                let res = conn.execute(
                    "UPDATE runtime_meta SET paused = ?1, pause_epoch = ?2, updated_at_ms = ?3
                     WHERE id = 1 AND pause_epoch < ?2",
                    params![if paused { 1 } else { 0 }, pause_epoch as i64, now_ms],
                );
                let out = match res {
                    Ok(1) => PausePersistOutcome::Persisted,
                    Ok(_) => PausePersistOutcome::StaleEpoch,
                    Err(_) => PausePersistOutcome::Failed,
                };
                let _ = tx.send(out);
            }),
        );
        if enq.is_err() {
            return PausePersistOutcome::Failed;
        }
        match rx.recv_timeout(timeout) {
            Ok(out) => out,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if token
                    .compare_exchange(
                        OP_PENDING,
                        OP_CANCELLED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    PausePersistOutcome::TimedOutNotExecuted
                } else {
                    PausePersistOutcome::TimedOutWhileExecuting
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => PausePersistOutcome::Failed,
        }
    }

    /// Convenience wrapper preserving `Result<(), StoreError>` for callers/tests.
    pub fn persist_pause_state_bounded(
        &self,
        paused: bool,
        pause_epoch: u64,
        now_ms: i64,
        timeout: Duration,
    ) -> Result<(), StoreError> {
        match self.persist_pause_state_cancellable(paused, pause_epoch, now_ms, timeout) {
            PausePersistOutcome::Persisted => Ok(()),
            PausePersistOutcome::StaleEpoch => Err(StoreError::StalePauseEpoch),
            PausePersistOutcome::TimedOutNotExecuted
            | PausePersistOutcome::TimedOutWhileExecuting => Err(StoreError::PersistenceTimedOut),
            PausePersistOutcome::Failed => Err(StoreError::ActorClosed),
        }
    }

    /// Deterministic outbound transaction (ACL -> Idempotency zero-deduct -> Pause -> Budget Carve -> InFlight).
    pub fn begin_outbound(
        &self,
        req: OutboundBeginRequest,
    ) -> Result<OutboundBeginOutcome, StoreError> {
        self.begin_outbound_if_allowed(req, true)
    }

    /// An existing, authorized operation is still reconcilable when routing
    /// policy has changed. A lookup-only miss must not spend a send slot.
    pub fn begin_outbound_if_allowed(
        &self,
        req: OutboundBeginRequest,
        allow_new: bool,
    ) -> Result<OutboundBeginOutcome, StoreError> {
        let live_paused = Arc::clone(&self.live_paused);
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let caller_str = req.caller.to_string();

            // Step 1: Object-level ACL BEFORE idempotency fast-return.
            let (reply_chain, resolved_to) = if req.op_type == OpType::Reply {
                let parent_id = req.reply_to.as_deref().ok_or_else(|| {
                    StoreError::ReplyAuthorizationFailed("missing reply_to".into())
                })?;
                let row: Option<(String, String, String)> = tx
                    .query_row(
                        "SELECT thread_chain_id, from_address, to_address FROM inbound_messages WHERE msg_id = ?1",
                        params![parent_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                let (chain_id, orig_from, orig_to) = row.ok_or_else(|| {
                    StoreError::ReplyAuthorizationFailed("parent inbound record not found".into())
                })?;
                if orig_to != caller_str {
                    return Err(StoreError::ReplyAuthorizationFailed(
                        "caller is not the original recipient".into(),
                    ));
                }
                let to_addr = Address::parse(&orig_from)?;
                (Some(chain_id), to_addr)
            } else {
                let to_addr = req
                    .to
                    .clone()
                    .unwrap_or_else(|| Address {
                        host: req.to_host.clone(),
                        client: req.caller.client,
                        session_id: "__pending_start__".into(),
                    });
                (None, to_addr)
            };

            // Step 2: Business Idempotency lookup (zero budget deduction on hit).
            if let Some(ref idem_key) = req.idempotency_key {
                if let Some((fp, receipt)) = lookup_outbound_by_idem(&tx, &caller_str, req.op_type, idem_key)? {
                    if fp == req.fingerprint {
                        tx.commit()?;
                        return Ok(OutboundBeginOutcome::IdempotentHit(receipt));
                    } else {
                        return Err(StoreError::IdempotencyConflict);
                    }
                }
            }

            // Step 3: Pause check (enforces live AtomicBool, captured memory_paused, and SQLite pause - R-02!).
            if req.memory_paused
                || live_paused.load(Ordering::SeqCst)
                || read_pause_state(&tx)?.paused
            {
                return Err(StoreError::MeshPaused);
            }

            if !allow_new {
                return Err(StoreError::NewOutboundDisabled);
            }

            // Step 4: Sliding-window rate budgets (persisted across restarts).
            check_and_record_rates(&tx, &caller_str, &req.caller.host, req.now_ms)?;

            // Step 5: Chain inheritance & Budget Carving (`1 + grant <= local_remaining`).
            let (chain_id, local_rem) = if let Some(chain_id) = reply_chain {
                let rem = get_chain_remaining(&tx, &chain_id, &caller_str)?;
                (chain_id, rem)
            } else if req.proven_human_turn {
                let new_chain = Uuid::new_v4().hyphenated().to_string();
                set_chain_remaining(&tx, &new_chain, &caller_str, req.max_hops, req.now_ms)?;
                (new_chain, req.max_hops)
            } else {
                // Check active inbound chains held by this session.
                let mut stmt = tx.prepare(
                    "SELECT DISTINCT thread_chain_id FROM inbound_messages WHERE to_address = ?1 AND expires_at_ms > ?2",
                )?;
                let chains: Vec<String> = stmt
                    .query_map(params![&caller_str, req.now_ms - RECEIPT_RETENTION_MS], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
                drop(stmt);
                match chains.len() {
                    0 => {
                        let new_chain = Uuid::new_v4().hyphenated().to_string();
                        set_chain_remaining(&tx, &new_chain, &caller_str, req.max_hops, req.now_ms)?;
                        (new_chain, req.max_hops)
                    }
                    1 => {
                        let c = chains[0].clone();
                        let rem = get_chain_remaining(&tx, &c, &caller_str)?;
                        (c, rem)
                    }
                    _ => return Err(StoreError::ChainAmbiguous),
                }
            };

            if local_rem < 1 {
                return Err(StoreError::HopBudgetExhausted);
            }
            let max_grant = local_rem - 1;
            let budget_grant = match req.requested_grant {
                Some(g) if g <= max_grant => g,
                Some(_) => return Err(StoreError::HopBudgetExhausted),
                None => max_grant,
            };
            let after_rem = local_rem - 1 - budget_grant;
            set_chain_remaining(&tx, &chain_id, &caller_str, after_rem, req.now_ms)?;

            // Step 6: Persist outbound message as `in_flight`.
            tx.execute(
                "INSERT INTO outbound_messages (
                    msg_id, caller_address, op_type, idempotency_key, fingerprint,
                    thread_chain_id, reply_to, from_address, to_address, to_host,
                    budget_grant, state, created_at_ms, updated_at_ms, expires_at_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
                params![
                    &req.msg_id,
                    &caller_str,
                    req.op_type.as_str(),
                    req.idempotency_key.as_deref(),
                    &req.fingerprint,
                    &chain_id,
                    req.reply_to.as_deref(),
                    &caller_str,
                    resolved_to.to_string(),
                    &resolved_to.host,
                    budget_grant as i64,
                    MessageState::InFlight.as_str(),
                    req.now_ms,
                    req.now_ms,
                    req.expires_at_ms,
                ],
            )?;
            tx.commit()?;

            Ok(OutboundBeginOutcome::Started {
                msg_id: req.msg_id,
                thread_chain_id: chain_id,
                budget_grant,
                to_address: resolved_to,
            })
        })
    }

    /// Deterministic 6-step inbound deliver transaction:
    /// Step 1 ACL -> Step 2 Atomic Nonce -> Step 3 Idempotency (zero budget write) -> Step 4 Pause & Additive Budget Credit -> Step 5 Persist Received.
    pub fn begin_inbound_deliver(
        &self,
        req: InboundDeliverRequest,
    ) -> Result<InboundBeginOutcome, StoreError> {
        let live_paused = Arc::clone(&self.live_paused);
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let from_str = req.from.to_string();
            let to_str = req.to.to_string();
            let op_type = if req.reply_to.is_some() {
                OpType::Reply
            } else {
                OpType::Send
            };

            // Step 1: Object-level ACL BEFORE Nonce and BEFORE Idempotency!
            if let Some(ref parent_id) = req.reply_to {
                let row: Option<(String, String, String, String)> = tx
                    .query_row(
                        "SELECT thread_chain_id, from_address, to_address, to_host FROM outbound_messages WHERE msg_id = ?1",
                        params![parent_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?;
                let (orig_chain, orig_from, orig_to, orig_to_host) = row.ok_or_else(|| {
                    StoreError::ReplyAuthorizationFailed("original outbound record not found".into())
                })?;
                if orig_to != from_str
                    || orig_from != to_str
                    || orig_to_host != req.authenticated_from_host
                    || orig_chain != req.thread_chain_id
                {
                    return Err(StoreError::ReplyAuthorizationFailed(
                        "reply sender, recipient, host, or chain mismatch".into(),
                    ));
                }
            }

            // Step 2: Atomic Nonce registration (PK rejects replay).
            insert_nonce_atomic(&tx, &req.authenticated_from_host, &req.nonce, req.now_ms)?;

            // Step 3: Business Idempotency lookup (zero budget credit on hit).
            if let Some((fp, receipt)) = lookup_inbound_duplicate(
                &tx,
                &req.authenticated_from_host,
                &req.msg_id,
                &from_str,
                op_type,
                req.idempotency_key.as_deref(),
            )? {
                if fp == req.fingerprint {
                    tx.commit()?;
                    return Ok(InboundBeginOutcome::IdempotentHit(receipt));
                } else {
                    return Err(StoreError::IdempotencyConflict);
                }
            }

            // Step 4: Pause check (live AtomicBool + memory + SQLite - R-02) + Additive Budget Credit.
            if req.memory_paused
                || live_paused.load(Ordering::SeqCst)
                || read_pause_state(&tx)?.paused
            {
                return Err(StoreError::MeshPaused);
            }
            add_chain_remaining(
                &tx,
                &req.thread_chain_id,
                &to_str,
                req.budget_grant,
                req.now_ms,
            )?;

            // Step 5: Persist `received` receipt and commit.
            tx.execute(
                "INSERT INTO inbound_messages (
                    from_host, msg_id, op_type, idempotency_key, fingerprint,
                    thread_chain_id, reply_to, from_address, to_address,
                    budget_grant, state, created_at_ms, updated_at_ms, expires_at_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                params![
                    &req.authenticated_from_host,
                    &req.msg_id,
                    op_type.as_str(),
                    req.idempotency_key.as_deref(),
                    &req.fingerprint,
                    &req.thread_chain_id,
                    req.reply_to.as_deref(),
                    &from_str,
                    &to_str,
                    req.budget_grant as i64,
                    MessageState::Received.as_str(),
                    req.now_ms,
                    req.now_ms,
                    req.expires_at_ms,
                ],
            )?;
            tx.commit()?;
            Ok(InboundBeginOutcome::AcceptedNew { msg_id: req.msg_id })
        })
    }

    /// Deterministic inbound `start_session` transaction:
    /// Exclusively credits `pending_session_budgets` (NEVER `chain_budgets`) before spawn!
    pub fn begin_inbound_start(
        &self,
        req: InboundStartRequest,
    ) -> Result<InboundBeginOutcome, StoreError> {
        let live_paused = Arc::clone(&self.live_paused);
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let from_str = req.from.to_string();

            // Step 2: Atomic Nonce registration.
            insert_nonce_atomic(&tx, &req.authenticated_from_host, &req.nonce, req.now_ms)?;

            // Step 3: Business Idempotency lookup (zero budget write on hit).
            if let Some((fp, receipt)) = lookup_inbound_duplicate(
                &tx,
                &req.authenticated_from_host,
                &req.msg_id,
                &from_str,
                OpType::StartSession,
                req.idempotency_key.as_deref(),
            )? {
                if fp == req.fingerprint {
                    tx.commit()?;
                    return Ok(InboundBeginOutcome::IdempotentHit(receipt));
                } else {
                    return Err(StoreError::IdempotencyConflict);
                }
            }

            // Step 4: Pause check (live AtomicBool + memory + SQLite - R-02) + Exclusive Escrow.
            if req.memory_paused
                || live_paused.load(Ordering::SeqCst)
                || read_pause_state(&tx)?.paused
            {
                return Err(StoreError::MeshPaused);
            }
            tx.execute(
                "INSERT INTO pending_session_budgets (msg_id, thread_chain_id, budget_grant, state, updated_at_ms)
                 VALUES (?1, ?2, ?3, 'pending', ?4)",
                params![
                    &req.msg_id,
                    &req.thread_chain_id,
                    req.budget_grant as i64,
                    req.now_ms,
                ],
            )?;

            // Step 5: Persist `received` start record.
            let pending_target = format!("{}/start/{}", req.target_host, req.msg_id);
            tx.execute(
                "INSERT INTO inbound_messages (
                    from_host, msg_id, op_type, idempotency_key, fingerprint,
                    thread_chain_id, reply_to, from_address, to_address,
                    budget_grant, state, created_at_ms, updated_at_ms, expires_at_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,NULL,?7,?8,?9,?10,?11,?12,?13)",
                params![
                    &req.authenticated_from_host,
                    &req.msg_id,
                    OpType::StartSession.as_str(),
                    req.idempotency_key.as_deref(),
                    &req.fingerprint,
                    &req.thread_chain_id,
                    &from_str,
                    &pending_target,
                    req.budget_grant as i64,
                    MessageState::Received.as_str(),
                    req.now_ms,
                    req.now_ms,
                    req.expires_at_ms,
                ],
            )?;
            tx.commit()?;
            Ok(InboundBeginOutcome::AcceptedNew { msg_id: req.msg_id })
        })
    }

    pub fn mark_inbound_dispatching(
        &self,
        from_host: &str,
        msg_id: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let changed = conn.execute(
                "UPDATE inbound_messages SET state = ?1, updated_at_ms = ?2
                 WHERE from_host = ?3 AND msg_id = ?4 AND state = ?5",
                params![
                    MessageState::Dispatching.as_str(),
                    now_ms,
                    &from_host,
                    &msg_id,
                    MessageState::Received.as_str(),
                ],
            )?;
            if changed == 0 {
                return Err(StoreError::InvalidTransition(
                    "inbound message not in received state".into(),
                ));
            }
            Ok(())
        })
    }

    /// Authoritative pre-host guard for file mailbox dispatch targeting the exact composite
    /// primary key `(from_host, msg_id)` (P0-01): atomically transitions `received -> dispatching`
    /// returning `Ok(true)` ONLY if that exact row was still in `received` state.
    pub fn try_transition_inbound_to_dispatching(
        &self,
        from_host: &str,
        msg_id: &str,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let changed = conn.execute(
                "UPDATE inbound_messages SET state = ?1, updated_at_ms = ?2
                 WHERE from_host = ?3 AND msg_id = ?4 AND state = ?5",
                params![
                    MessageState::Dispatching.as_str(),
                    now_ms,
                    &from_host,
                    &msg_id,
                    MessageState::Received.as_str(),
                ],
            )?;
            Ok(changed == 1)
        })
    }

    /// Returns whether the exact composite key `(from_host, msg_id)` is still in `received` state.
    pub fn is_inbound_dispatchable(
        &self,
        from_host: &str,
        msg_id: &str,
    ) -> Result<bool, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let state: Option<String> = conn
                .query_row(
                    "SELECT state FROM inbound_messages WHERE from_host = ?1 AND msg_id = ?2",
                    params![&from_host, &msg_id],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(state.as_deref() == Some(MessageState::Received.as_str()))
        })
    }

    /// Looks up `expires_at_ms` for an exact composite PK `(from_host, msg_id)` currently in `received` state (P1-4).
    pub fn lookup_inbound_mailbox_meta(
        &self,
        from_host: &str,
        msg_id: &str,
    ) -> Result<Option<i64>, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let exp: Option<i64> = conn
                .query_row(
                    "SELECT expires_at_ms FROM inbound_messages
                     WHERE from_host = ?1 AND msg_id = ?2 AND state = 'received'",
                    params![&from_host, &msg_id],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(exp)
        })
    }

    /// Atomically transitions `(from_host, msg_id)` from `received` to `dispatching` ONLY when
    /// `to_address == expected_to_address` (P1-1: prevents cross-client/cross-session plugin hijack).
    pub fn try_transition_inbound_to_dispatching_owned(
        &self,
        from_host: &str,
        msg_id: &str,
        expected_to_address: &str,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        let expected_to = expected_to_address.to_owned();
        self.exec(false, move |conn| {
            let changed = conn.execute(
                "UPDATE inbound_messages SET state = 'dispatching', updated_at_ms = ?1
                 WHERE from_host = ?2 AND msg_id = ?3 AND to_address = ?4 AND state = 'received'",
                params![now_ms, &from_host, &msg_id, &expected_to],
            )?;
            Ok(changed == 1)
        })
    }

    /// Monotonically reconciles `(from_host, msg_id)` ONLY when `to_address == expected_to_address` (P1-1).
    pub fn reconcile_inbound_monotonic_owned(
        &self,
        from_host: &str,
        msg_id: &str,
        expected_to_address: &str,
        new_state: MessageState,
        reason: Option<String>,
        turn_id: Option<String>,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        let expected_to = expected_to_address.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let actual_to: Option<String> = tx
                .query_row(
                    "SELECT to_address FROM inbound_messages WHERE from_host = ?1 AND msg_id = ?2",
                    params![&from_host, &msg_id],
                    |r| r.get(0),
                )
                .optional()?;
            match actual_to {
                None => return Err(StoreError::NotFound),
                Some(ref to) if to != &expected_to => {
                    return Err(StoreError::UnauthorizedAccess);
                }
                Some(_) => {}
            }
            let current = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            if new_state.rank() > current.state.rank() {
                tx.execute(
                    "UPDATE inbound_messages SET state = ?1, reason = COALESCE(?2, reason), turn_id = COALESCE(?3, turn_id), updated_at_ms = ?4
                     WHERE from_host = ?5 AND msg_id = ?6 AND to_address = ?7",
                    params![
                        new_state.as_str(),
                        reason.as_deref(),
                        turn_id.as_deref(),
                        now_ms,
                        &from_host,
                        &msg_id,
                        &expected_to,
                    ],
                )?;
            }
            let updated = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(updated)
        })
    }

    /// Reconciles a pre-dispatch `Refused`/`Expired` report without an active permit (Round 2 P2-a):
    /// ONLY transitions rows still in `Prepared`/`InFlight`/`Received`/`Dispatching` so a no-permit
    /// refusal can NEVER overwrite a terminal `Queued`/`Held`/`Started`/`Steered`/`StoredForPickup`/`Uncertain`.
    pub fn reconcile_inbound_pre_dispatch_refusal_owned(
        &self,
        from_host: &str,
        msg_id: &str,
        expected_to_address: &str,
        new_state: MessageState,
        reason: Option<String>,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        let expected_to = expected_to_address.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let actual_to: Option<String> = tx
                .query_row(
                    "SELECT to_address FROM inbound_messages WHERE from_host = ?1 AND msg_id = ?2",
                    params![&from_host, &msg_id],
                    |r| r.get(0),
                )
                .optional()?;
            match actual_to {
                None => return Err(StoreError::NotFound),
                Some(ref to) if to != &expected_to => return Err(StoreError::UnauthorizedAccess),
                Some(_) => {}
            }
            let current = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            if matches!(
                current.state,
                MessageState::Prepared
                    | MessageState::InFlight
                    | MessageState::Received
                    | MessageState::Dispatching
            ) && matches!(new_state, MessageState::Refused | MessageState::Expired)
            {
                tx.execute(
                    "UPDATE inbound_messages SET state = ?1, reason = COALESCE(?2, reason), updated_at_ms = ?3
                     WHERE from_host = ?4 AND msg_id = ?5 AND to_address = ?6",
                    params![
                        new_state.as_str(),
                        reason.as_deref(),
                        now_ms,
                        &from_host,
                        &msg_id,
                        &expected_to,
                    ],
                )?;
            }
            let updated = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(updated)
        })
    }

    /// Reads the current authoritative receipt for an exact `(from_host, msg_id)` inbound row.
    pub fn get_inbound_receipt(
        &self,
        from_host: &str,
        msg_id: &str,
    ) -> Result<Option<Receipt>, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let row: Option<(String, Option<String>, Option<String>, i64)> = conn
                .query_row(
                    "SELECT state, reason, turn_id, updated_at_ms FROM inbound_messages
                     WHERE from_host = ?1 AND msg_id = ?2",
                    params![&from_host, &msg_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            match row {
                None => Ok(None),
                Some((st, reason, turn_id, updated_at_ms)) => {
                    let state = MessageState::parse(&st).unwrap_or(MessageState::Uncertain);
                    Ok(Some(Receipt {
                        msg_id,
                        state,
                        reason,
                        turn_id,
                        bound_session_address: None,
                        updated_at_ms,
                    }))
                }
            }
        })
    }

    /// Monotonically updates an inbound receipt (never downgrades confirmed terminal to `Uncertain`).
    pub fn reconcile_inbound_monotonic(
        &self,
        from_host: &str,
        msg_id: &str,
        new_state: MessageState,
        reason: Option<String>,
        turn_id: Option<String>,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let current = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            if new_state.rank() > current.state.rank() {
                tx.execute(
                    "UPDATE inbound_messages SET state = ?1, reason = COALESCE(?2, reason), turn_id = COALESCE(?3, turn_id), updated_at_ms = ?4
                     WHERE from_host = ?5 AND msg_id = ?6",
                    params![
                        new_state.as_str(),
                        reason.as_deref(),
                        turn_id.as_deref(),
                        now_ms,
                        &from_host,
                        &msg_id,
                    ],
                )?;
            }
            let updated = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(updated)
        })
    }

    /// Monotonically reconciles ALL inbound rows matching `msg_id` across hosts (used ONLY by
    /// `B0` corrupt-lock recovery when both `.claim` and sibling `.json` lost `from_host` - P0-01).
    pub fn reconcile_all_inbound_by_msg_id_monotonic(
        &self,
        msg_id: &str,
        new_state: MessageState,
        reason: Option<String>,
        turn_id: Option<String>,
        now_ms: i64,
    ) -> Result<usize, StoreError> {
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let hosts: Vec<String> = {
                let mut stmt = tx.prepare(
                    "SELECT from_host FROM inbound_messages WHERE msg_id = ?1",
                )?;
                let rows = stmt
                    .query_map(params![&msg_id], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                rows
            };
            let mut updated_count = 0usize;
            for from_host in hosts {
                if let Some(current) = load_inbound_receipt(&tx, &from_host, &msg_id)? {
                    if new_state.rank() > current.state.rank() {
                        tx.execute(
                            "UPDATE inbound_messages SET state = ?1, reason = COALESCE(?2, reason), turn_id = COALESCE(?3, turn_id), updated_at_ms = ?4
                             WHERE from_host = ?5 AND msg_id = ?6",
                            params![
                                new_state.as_str(),
                                reason.as_deref(),
                                turn_id.as_deref(),
                                now_ms,
                                &from_host,
                                &msg_id,
                            ],
                        )?;
                        updated_count += 1;
                    }
                }
            }
            tx.commit()?;
            Ok(updated_count)
        })
    }

    /// Outcome C: Confirmed session creation -> atomically bind pending budget once into `chain_budgets`.
    pub fn resolve_pending_start_bound(
        &self,
        from_host: &str,
        msg_id: &str,
        new_session: Address,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let row: Option<(String, i64, String)> = tx
                .query_row(
                    "SELECT thread_chain_id, budget_grant, state FROM pending_session_budgets WHERE msg_id = ?1",
                    params![&msg_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let (chain_id, grant, pstate) = row.ok_or(StoreError::NotFound)?;
            if pstate != "pending" && pstate != "frozen" {
                return Err(StoreError::InvalidTransition(format!(
                    "pending start budget in terminal state {pstate}"
                )));
            }
            let addr_str = new_session.to_string();
            add_chain_remaining(&tx, &chain_id, &addr_str, grant as u32, now_ms)?;
            tx.execute(
                "UPDATE pending_session_budgets SET state = 'bound', bound_session_address = ?1, updated_at_ms = ?2 WHERE msg_id = ?3",
                params![&addr_str, now_ms, &msg_id],
            )?;
            tx.execute(
                "UPDATE inbound_messages SET state = ?1, bound_session_address = ?2, to_address = ?2, updated_at_ms = ?3
                 WHERE from_host = ?4 AND msg_id = ?5",
                params![MessageState::Started.as_str(), &addr_str, now_ms, &from_host, &msg_id],
            )?;
            let receipt = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(receipt)
        })
    }

    /// Outcome A: Proven NOT created (pre-dispatch refused / explicit host creation failure) -> `retired`.
    /// Requires exactly 1 valid `pending -> retired` escrow transition BEFORE mutating the receipt.
    pub fn resolve_pending_start_retired(
        &self,
        from_host: &str,
        msg_id: &str,
        reason: String,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let changed = tx.execute(
                "UPDATE pending_session_budgets SET state = 'retired', updated_at_ms = ?1
                 WHERE msg_id = ?2 AND state = 'pending'",
                params![now_ms, &msg_id],
            )?;
            if changed != 1 {
                return Err(StoreError::InvalidTransition(
                    "pending start budget is not in pending state for retirement".into(),
                ));
            }
            tx.execute(
                "UPDATE inbound_messages SET state = ?1, reason = ?2, updated_at_ms = ?3
                 WHERE from_host = ?4 AND msg_id = ?5",
                params![MessageState::Refused.as_str(), &reason, now_ms, &from_host, &msg_id],
            )?;
            let receipt = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(receipt)
        })
    }

    /// Outcome B: Uncertain creation outcome (dispatching timeout/crash) -> `frozen`.
    /// Requires exactly 1 valid `pending -> frozen` escrow transition BEFORE mutating the receipt.
    pub fn resolve_pending_start_frozen(
        &self,
        from_host: &str,
        msg_id: &str,
        reason: String,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let changed = tx.execute(
                "UPDATE pending_session_budgets SET state = 'frozen', updated_at_ms = ?1
                 WHERE msg_id = ?2 AND state = 'pending'",
                params![now_ms, &msg_id],
            )?;
            if changed != 1 {
                return Err(StoreError::InvalidTransition(
                    "pending start budget is not in pending state for freeze".into(),
                ));
            }
            let current = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            if MessageState::Uncertain.rank() > current.state.rank() {
                tx.execute(
                    "UPDATE inbound_messages SET state = ?1, reason = ?2, updated_at_ms = ?3
                     WHERE from_host = ?4 AND msg_id = ?5",
                    params![MessageState::Uncertain.as_str(), &reason, now_ms, &from_host, &msg_id],
                )?;
            }
            let receipt = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(receipt)
        })
    }

    pub fn update_outbound_state(
        &self,
        msg_id: &str,
        new_state: MessageState,
        reason: Option<String>,
        turn_id: Option<String>,
        bound_session: Option<Address>,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let current = load_outbound_receipt(&tx, &msg_id)?.ok_or(StoreError::NotFound)?;
            if new_state.rank() > current.state.rank() {
                let bound_str = bound_session.as_ref().map(ToString::to_string);
                let bound_host = bound_session.as_ref().map(|a| a.host.clone());
                tx.execute(
                    "UPDATE outbound_messages
                     SET state = ?1,
                         reason = COALESCE(?2, reason),
                         turn_id = COALESCE(?3, turn_id),
                         bound_session_address = COALESCE(?4, bound_session_address),
                         to_address = COALESCE(?4, to_address),
                         to_host = COALESCE(?7, to_host),
                         updated_at_ms = ?5
                     WHERE msg_id = ?6",
                    params![
                        new_state.as_str(),
                        reason.as_deref(),
                        turn_id.as_deref(),
                        bound_str.as_deref(),
                        now_ms,
                        &msg_id,
                        bound_host.as_deref(),
                    ],
                )?;
            }
            let updated = load_outbound_receipt(&tx, &msg_id)?.ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(updated)
        })
    }

    /// Startup crash recovery (MUST be called AFTER mailbox Phase A/B reconciliation).
    pub fn recover_on_startup(&self, now_ms: i64) -> Result<StartupRecoveryReport, StoreError> {
        self.exec(true, move |conn| {
            let tx = conn.transaction()?;

            // 1. Outbound `in_flight` -> `uncertain` (never auto-resend).
            let out_uncertain = tx.execute(
                "UPDATE outbound_messages SET state = 'uncertain', reason = 'daemon_restarted_in_flight', updated_at_ms = ?1
                 WHERE state = 'in_flight'",
                params![now_ms],
            )?;

            // 2. Inbound `received` (provably pre-dispatch!) -> `refused(daemon_restarted_before_dispatch)`
            //    and matching `pending_session_budgets` -> `retired`.
            let retired = tx.execute(
                "UPDATE pending_session_budgets SET state = 'retired', updated_at_ms = ?1
                 WHERE state = 'pending' AND msg_id IN (SELECT msg_id FROM inbound_messages WHERE state = 'received')",
                params![now_ms],
            )?;
            let in_refused = tx.execute(
                "UPDATE inbound_messages SET state = 'refused', reason = 'daemon_restarted_before_dispatch', updated_at_ms = ?1
                 WHERE state = 'received'",
                params![now_ms],
            )?;

            // 3. Remaining inbound `dispatching` (not already reconciled by Phase A) -> `uncertain`
            //    and matching `pending_session_budgets` -> `frozen`.
            let frozen = tx.execute(
                "UPDATE pending_session_budgets SET state = 'frozen', updated_at_ms = ?1
                 WHERE state = 'pending' AND msg_id IN (SELECT msg_id FROM inbound_messages WHERE state = 'dispatching')",
                params![now_ms],
            )?;
            let in_uncertain = tx.execute(
                "UPDATE inbound_messages SET state = 'uncertain', reason = 'daemon_restarted_during_dispatch', updated_at_ms = ?1
                 WHERE state = 'dispatching'",
                params![now_ms],
            )?;

            tx.commit()?;
            Ok(StartupRecoveryReport {
                outbound_in_flight_to_uncertain: out_uncertain,
                inbound_received_to_refused: in_refused,
                inbound_dispatching_to_uncertain: in_uncertain,
                pending_starts_retired: retired,
                pending_starts_frozen: frozen,
            })
        })
    }

    /// Object-level ACL status query for local caller (`caller == from || caller == to`).
    pub fn get_status_for_caller(
        &self,
        msg_id: &str,
        caller: &Address,
    ) -> Result<Receipt, StoreError> {
        let msg_id = msg_id.to_owned();
        let caller_str = caller.to_string();
        self.exec(false, move |conn| {
            let out_row: Option<(String, String)> = conn
                .query_row(
                    "SELECT from_address, to_address FROM outbound_messages WHERE msg_id = ?1",
                    params![&msg_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((from_a, to_a)) = out_row {
                if from_a == caller_str || to_a == caller_str {
                    return load_outbound_receipt(conn, &msg_id)?.ok_or(StoreError::NotFound);
                }
                return Err(StoreError::UnauthorizedAccess);
            }
            let in_row: Option<(String, String, String)> = conn
                .query_row(
                    "SELECT from_host, from_address, to_address FROM inbound_messages WHERE msg_id = ?1",
                    params![&msg_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            if let Some((from_host, from_a, to_a)) = in_row {
                if from_a == caller_str || to_a == caller_str {
                    return load_inbound_receipt(conn, &from_host, &msg_id)?
                        .ok_or(StoreError::NotFound);
                }
                return Err(StoreError::UnauthorizedAccess);
            }
            Err(StoreError::NotFound)
        })
    }

    /// Peer receipt reconciliation (`X-Mesh-From-Host == inbound.from_host`).
    pub fn get_receipt_for_peer(
        &self,
        msg_id: &str,
        authenticated_from_host: &str,
    ) -> Result<Option<Receipt>, StoreError> {
        let msg_id = msg_id.to_owned();
        let host = authenticated_from_host.to_owned();
        self.exec(false, move |conn| load_inbound_receipt(conn, &host, &msg_id))
    }

    /// Returns `(from_host, op_type, to_address)` for a local inbound `uncertain` record so
    /// read-only adapter reconciliation (`thread/queue/list`, Antigravity `agentmesh:<msg_id>` tags)
    /// can monotonically upgrade it without ever re-submitting.
    pub fn get_inbound_reconcile_target(
        &self,
        msg_id: &str,
    ) -> Result<Option<(String, String, String)>, StoreError> {
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            conn.query_row(
                "SELECT from_host, op_type, to_address FROM inbound_messages WHERE msg_id = ?1",
                params![&msg_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(StoreError::from)
        })
    }

    /// Registers a transport nonce atomically for read-only authenticated peer endpoints
    /// (`/v1/health`, `/v1/sessions`, `/v1/receipt/:msg_id`) to prevent replay.
    pub fn record_read_nonce(
        &self,
        from_host: &str,
        nonce: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let from_host = from_host.to_owned();
        let nonce = nonce.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            insert_nonce_atomic(&tx, &from_host, &nonce, now_ms)?;
            tx.commit()?;
            Ok(())
        })
    }

    pub fn get_chain_remaining_for_session(
        &self,
        thread_chain_id: &str,
        session: &Address,
    ) -> Result<u32, StoreError> {
        let chain = thread_chain_id.to_owned();
        let sess = session.to_string();
        self.exec(false, move |conn| get_chain_remaining(conn, &chain, &sess))
    }

    pub fn get_pending_start_budget_state(&self, msg_id: &str) -> Result<Option<String>, StoreError> {
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            conn.query_row(
                "SELECT state FROM pending_session_budgets WHERE msg_id = ?1",
                params![&msg_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(StoreError::from)
        })
    }

    pub fn store_pickup_reply(
        &self,
        reply_id: String,
        parent_msg_id: String,
        owner: Address,
        from: Address,
        text: String,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.exec(false, move |conn| {
            conn.execute(
                "INSERT INTO pickup_replies (reply_id, parent_msg_id, owner_address, from_address, text_payload, state, created_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'stored', ?6, ?7)",
                params![
                    &reply_id,
                    &parent_msg_id,
                    owner.to_string(),
                    from.to_string(),
                    &text,
                    now_ms,
                    now_ms + PICKUP_TTL_MS,
                ],
            )?;
            Ok(())
        })
    }

    /// Atomically stores a reply in `pickup_replies` AND marks `(from_host, msg_id)` as
    /// `StoredForPickup` in ONE transaction (P1-6). Allows upgrading `Refused`/`Expired`
    /// replies from a local mailbox plugin to `StoredForPickup`, while NEVER overwriting
    /// `Queued`/`Started`/`Steered`/`Held`/`Accepted`/`Uncertain`.
    pub fn store_pickup_reply_and_reconcile_inbound(
        &self,
        from_host: &str,
        msg_id: &str,
        parent_msg_id: String,
        owner: Address,
        from: Address,
        text: String,
        reason: Option<String>,
        now_ms: i64,
    ) -> Result<Receipt, StoreError> {
        let from_host = from_host.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let current = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            if matches!(
                current.state,
                MessageState::Prepared
                    | MessageState::InFlight
                    | MessageState::Received
                    | MessageState::Dispatching
                    | MessageState::Refused
                    | MessageState::Expired
            ) {
                tx.execute(
                    "INSERT OR IGNORE INTO pickup_replies (reply_id, parent_msg_id, owner_address, from_address, text_payload, state, created_at_ms, expires_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, 'stored', ?6, ?7)",
                    params![
                        &msg_id,
                        &parent_msg_id,
                        owner.to_string(),
                        from.to_string(),
                        &text,
                        now_ms,
                        now_ms + PICKUP_TTL_MS,
                    ],
                )?;
                tx.execute(
                    "UPDATE inbound_messages SET state = 'stored_for_pickup', reason = COALESCE(?1, reason), updated_at_ms = ?2
                     WHERE from_host = ?3 AND msg_id = ?4",
                    params![reason.as_deref(), now_ms, &from_host, &msg_id],
                )?;
            }
            let updated = load_inbound_receipt(&tx, &from_host, &msg_id)?
                .ok_or(StoreError::NotFound)?;
            tx.commit()?;
            Ok(updated)
        })
    }

    /// Fetches unacknowledged pickup replies strictly owned by `owner` (`stored -> fetched`).
    pub fn fetch_pickup_replies(
        &self,
        owner: &Address,
        parent_msg_id: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<PickupReply>, StoreError> {
        let owner_str = owner.to_string();
        let parent_filter = parent_msg_id.map(str::to_owned);
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            // Expire stale pickup replies & scrub payload text.
            tx.execute(
                "UPDATE pickup_replies SET state = 'expired', text_payload = NULL WHERE state IN ('stored','fetched') AND expires_at_ms <= ?1",
                params![now_ms],
            )?;
            let mut results = Vec::new();
            {
                let mut stmt = tx.prepare(
                    "SELECT reply_id, parent_msg_id, from_address, text_payload, created_at_ms
                     FROM pickup_replies
                     WHERE owner_address = ?1 AND state IN ('stored', 'fetched')
                       AND (?2 IS NULL OR parent_msg_id = ?2)
                     ORDER BY created_at_ms ASC",
                )?;
                let rows = stmt.query_map(params![&owner_str, parent_filter.as_deref()], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })?;
                for row in rows {
                    let (reply_id, p_id, from_s, text_opt, created_at_ms) = row?;
                    results.push(PickupReply {
                        reply_id,
                        parent_msg_id: p_id,
                        from: Address::parse(&from_s)?,
                        text: text_opt.unwrap_or_default(),
                        state: PickupState::Fetched,
                        created_at_ms,
                    });
                }
            }
            for item in &results {
                tx.execute(
                    "UPDATE pickup_replies SET state = 'fetched' WHERE reply_id = ?1 AND state = 'stored'",
                    params![&item.reply_id],
                )?;
            }
            tx.commit()?;
            Ok(results)
        })
    }

    /// Explicitly acknowledges pickup replies strictly owned by `owner` and scrubs payload text.
    pub fn ack_pickup_replies(
        &self,
        owner: &Address,
        reply_ids: &[String],
    ) -> Result<usize, StoreError> {
        let owner_str = owner.to_string();
        let ids = reply_ids.to_vec();
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            let mut count = 0;
            for id in &ids {
                count += tx.execute(
                    "UPDATE pickup_replies SET state = 'acknowledged', text_payload = NULL
                     WHERE reply_id = ?1 AND owner_address = ?2 AND state IN ('stored', 'fetched')",
                    params![id, &owner_str],
                )?;
            }
            tx.commit()?;
            Ok(count)
        })
    }

    /// Degrade-open watch event audit log (sanitized metadata only; failures never disrupt messaging).
    pub fn record_watch_event_best_effort(
        &self,
        event_identity: String,
        host: String,
        client: String,
        event_kind: String,
        notify_status: String,
        now_ms: i64,
    ) {
        let _ = self.enqueue(
            false,
            Box::new(move |conn| {
                let _ = conn.execute(
                    "INSERT INTO watch_events (event_identity, host, client, event_kind, notify_status, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![&event_identity, &host, &client, &event_kind, &notify_status, now_ms],
                );
            }),
        );
    }

    pub fn prune_expired(&self, now_ms: i64) -> Result<(), StoreError> {
        self.exec(false, move |conn| {
            let tx = conn.transaction()?;
            tx.execute("DELETE FROM seen_nonces WHERE expires_at_ms <= ?1", params![now_ms])?;
            tx.execute(
                "DELETE FROM rate_events WHERE created_at_ms <= ?1",
                params![now_ms - 3_600_000],
            )?;
            tx.execute(
                "UPDATE pickup_replies SET state = 'expired', text_payload = NULL WHERE state IN ('stored','fetched') AND expires_at_ms <= ?1",
                params![now_ms],
            )?;
            tx.execute(
                "DELETE FROM outbound_messages WHERE updated_at_ms <= ?1",
                params![now_ms - RECEIPT_RETENTION_MS],
            )?;
            tx.execute(
                "DELETE FROM inbound_messages WHERE updated_at_ms <= ?1",
                params![now_ms - RECEIPT_RETENTION_MS],
            )?;
            tx.commit()?;
            Ok(())
        })
    }
}

fn read_pause_state(conn: &Connection) -> Result<PauseState, StoreError> {
    let (paused, epoch): (i64, i64) = conn.query_row(
        "SELECT paused, pause_epoch FROM runtime_meta WHERE id = 1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(PauseState {
        paused: paused != 0,
        pause_epoch: epoch.max(0) as u64,
    })
}

fn insert_nonce_atomic(
    tx: &Transaction<'_>,
    from_host: &str,
    nonce: &str,
    now_ms: i64,
) -> Result<(), StoreError> {
    let inserted = tx.execute(
        "INSERT OR IGNORE INTO seen_nonces (from_host, nonce, expires_at_ms) VALUES (?1, ?2, ?3)",
        params![from_host, nonce, now_ms + NONCE_TTL_MS],
    )?;
    if inserted == 0 {
        return Err(StoreError::ReplayDetected);
    }
    Ok(())
}

fn get_chain_remaining(
    conn: &Connection,
    chain_id: &str,
    session_address: &str,
) -> Result<u32, StoreError> {
    let rem: Option<i64> = conn
        .query_row(
            "SELECT local_remaining FROM chain_budgets WHERE thread_chain_id = ?1 AND session_address = ?2",
            params![chain_id, session_address],
            |r| r.get(0),
        )
        .optional()?;
    Ok(rem.unwrap_or(0).max(0) as u32)
}

fn set_chain_remaining(
    tx: &Transaction<'_>,
    chain_id: &str,
    session_address: &str,
    remaining: u32,
    now_ms: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO chain_budgets (thread_chain_id, session_address, local_remaining, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(thread_chain_id, session_address)
         DO UPDATE SET local_remaining = excluded.local_remaining, updated_at_ms = excluded.updated_at_ms",
        params![chain_id, session_address, remaining as i64, now_ms],
    )?;
    Ok(())
}

/// Strictly additive budget credit: `budget_grant == 0` adds 0 and NEVER clears existing balance.
fn add_chain_remaining(
    tx: &Transaction<'_>,
    chain_id: &str,
    session_address: &str,
    delta: u32,
    now_ms: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO chain_budgets (thread_chain_id, session_address, local_remaining, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(thread_chain_id, session_address)
         DO UPDATE SET local_remaining = local_remaining + excluded.local_remaining, updated_at_ms = excluded.updated_at_ms",
        params![chain_id, session_address, delta as i64, now_ms],
    )?;
    Ok(())
}

fn check_and_record_rates(
    tx: &Transaction<'_>,
    session_addr: &str,
    host: &str,
    now_ms: i64,
) -> Result<(), StoreError> {
    let s_min: i64 = tx.query_row(
        "SELECT COUNT(*) FROM rate_events WHERE scope_kind = 'session' AND scope_key = ?1 AND created_at_ms > ?2",
        params![session_addr, now_ms - 60_000],
        |r| r.get(0),
    )?;
    if s_min >= SESSION_RATE_PER_MIN {
        return Err(StoreError::RateLimitExceeded("session_per_minute"));
    }
    let s_hr: i64 = tx.query_row(
        "SELECT COUNT(*) FROM rate_events WHERE scope_kind = 'session' AND scope_key = ?1 AND created_at_ms > ?2",
        params![session_addr, now_ms - 3_600_000],
        |r| r.get(0),
    )?;
    if s_hr >= SESSION_RATE_PER_HOUR {
        return Err(StoreError::RateLimitExceeded("session_per_hour"));
    }
    let h_hr: i64 = tx.query_row(
        "SELECT COUNT(*) FROM rate_events WHERE scope_kind = 'host' AND scope_key = ?1 AND created_at_ms > ?2",
        params![host, now_ms - 3_600_000],
        |r| r.get(0),
    )?;
    if h_hr >= HOST_RATE_PER_HOUR {
        return Err(StoreError::RateLimitExceeded("host_per_hour"));
    }
    tx.execute(
        "INSERT INTO rate_events (scope_kind, scope_key, created_at_ms) VALUES ('session', ?1, ?2)",
        params![session_addr, now_ms],
    )?;
    tx.execute(
        "INSERT INTO rate_events (scope_kind, scope_key, created_at_ms) VALUES ('host', ?1, ?2)",
        params![host, now_ms],
    )?;
    Ok(())
}

fn lookup_outbound_by_idem(
    tx: &Transaction<'_>,
    caller: &str,
    op_type: OpType,
    idem_key: &str,
) -> Result<Option<(String, Receipt)>, StoreError> {
    let row: Option<(String, String)> = tx
        .query_row(
            "SELECT msg_id, fingerprint FROM outbound_messages
             WHERE caller_address = ?1 AND op_type = ?2 AND idempotency_key = ?3",
            params![caller, op_type.as_str(), idem_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match row {
        Some((msg_id, fp)) => {
            let receipt = load_outbound_receipt(tx, &msg_id)?.ok_or(StoreError::NotFound)?;
            Ok(Some((fp, receipt)))
        }
        None => Ok(None),
    }
}

fn lookup_inbound_duplicate(
    tx: &Transaction<'_>,
    from_host: &str,
    msg_id: &str,
    from_address: &str,
    op_type: OpType,
    idem_key: Option<&str>,
) -> Result<Option<(String, Receipt)>, StoreError> {
    let by_pk: Option<String> = tx
        .query_row(
            "SELECT fingerprint FROM inbound_messages WHERE from_host = ?1 AND msg_id = ?2",
            params![from_host, msg_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(fp) = by_pk {
        let receipt = load_inbound_receipt(tx, from_host, msg_id)?.ok_or(StoreError::NotFound)?;
        return Ok(Some((fp, receipt)));
    }
    if let Some(key) = idem_key {
        let by_idem: Option<(String, String, String)> = tx
            .query_row(
                "SELECT from_host, msg_id, fingerprint FROM inbound_messages
                 WHERE from_address = ?1 AND op_type = ?2 AND idempotency_key = ?3",
                params![from_address, op_type.as_str(), key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((ehost, emsg, fp)) = by_idem {
            let receipt = load_inbound_receipt(tx, &ehost, &emsg)?.ok_or(StoreError::NotFound)?;
            return Ok(Some((fp, receipt)));
        }
    }
    Ok(None)
}

fn load_outbound_receipt(conn: &Connection, msg_id: &str) -> Result<Option<Receipt>, StoreError> {
    let row: Option<(String, String, Option<String>, Option<String>, Option<String>, i64)> = conn
        .query_row(
            "SELECT msg_id, state, reason, turn_id, bound_session_address, updated_at_ms
             FROM outbound_messages WHERE msg_id = ?1",
            params![msg_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .optional()?;
    row.map(row_to_receipt).transpose()
}

fn load_inbound_receipt(
    conn: &Connection,
    from_host: &str,
    msg_id: &str,
) -> Result<Option<Receipt>, StoreError> {
    let row: Option<(String, String, Option<String>, Option<String>, Option<String>, i64)> = conn
        .query_row(
            "SELECT msg_id, state, reason, turn_id, bound_session_address, updated_at_ms
             FROM inbound_messages WHERE from_host = ?1 AND msg_id = ?2",
            params![from_host, msg_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .optional()?;
    row.map(row_to_receipt).transpose()
}

fn row_to_receipt(
    row: (String, String, Option<String>, Option<String>, Option<String>, i64),
) -> Result<Receipt, StoreError> {
    let (msg_id, state_s, reason, turn_id, bound_s, updated_at_ms) = row;
    let bound_session_address = bound_s.as_deref().map(Address::parse).transpose()?;
    Ok(Receipt {
        msg_id,
        state: MessageState::parse(&state_s)?,
        reason,
        turn_id,
        bound_session_address,
        updated_at_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_protocol::ClientKind;

    fn addr(h: &str, c: ClientKind, s: &str) -> Address {
        Address::new(h, c, s).unwrap()
    }

    fn uuid_str() -> String {
        Uuid::new_v4().hyphenated().to_string()
    }

    #[test]
    fn acl_checked_before_idempotency_fast_return_on_cross_host_reply() {
        let store = MeshStore::open_in_memory().unwrap();
        let a = addr("mac", ClientKind::Codex, "sess-a");
        let b = addr("win", ClientKind::Antigravity, "sess-b");
        let c = addr("win", ClientKind::Codex, "sess-c");
        let now = 1_798_173_600_000;

        let orig_id = uuid_str();
        let started = store
            .begin_outbound(OutboundBeginRequest {
                msg_id: orig_id.clone(),
                op_type: OpType::Send,
                caller: a.clone(),
                to: Some(b.clone()),
                to_host: "win".into(),
                reply_to: None,
                idempotency_key: Some("k1".into()),
                fingerprint: "fp-orig".into(),
                max_hops: 10,
                requested_grant: Some(5),
                proven_human_turn: true,
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        let chain_id = match started {
            OutboundBeginOutcome::Started { thread_chain_id, .. } => thread_chain_id,
            _ => panic!("expected started"),
        };

        // Legitimate reply from B -> A succeeds.
        let reply_id = uuid_str();
        let ok = store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: reply_id.clone(),
                thread_chain_id: chain_id.clone(),
                reply_to: Some(orig_id.clone()),
                from: b.clone(),
                to: a.clone(),
                budget_grant: 4,
                idempotency_key: Some("rk1".into()),
                fingerprint: "fp-reply".into(),
                memory_paused: false,
                now_ms: now + 1000,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        assert!(matches!(ok, InboundBeginOutcome::AcceptedNew { .. }));

        // Unauthorized C tries to probe the same msg_id / reply_to -> MUST fail ACL BEFORE idempotency!
        let err = store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: reply_id,
                thread_chain_id: chain_id,
                reply_to: Some(orig_id),
                from: c,
                to: a,
                budget_grant: 0,
                idempotency_key: Some("rk1".into()),
                fingerprint: "fp-reply".into(),
                memory_paused: false,
                now_ms: now + 2000,
                expires_at_ms: now + 600_000,
            })
            .unwrap_err();
        assert!(matches!(err, StoreError::ReplyAuthorizationFailed(_)));
    }

    #[test]
    fn budget_grant_zero_is_strictly_additive_and_never_clears_balance() {
        let store = MeshStore::open_in_memory().unwrap();
        let a = addr("mac", ClientKind::Codex, "sess-a");
        let b = addr("win", ClientKind::Codex, "sess-b");
        let chain = uuid_str();
        let now = 1_798_173_600_000;

        // First branch credits 3.
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: uuid_str(),
                thread_chain_id: chain.clone(),
                reply_to: None,
                from: b.clone(),
                to: a.clone(),
                budget_grant: 3,
                idempotency_key: None,
                fingerprint: "fp1".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        assert_eq!(store.get_chain_remaining_for_session(&chain, &a).unwrap(), 3);

        // Second branch converges with budget_grant == 0 -> balance MUST remain 3!
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: uuid_str(),
                thread_chain_id: chain.clone(),
                reply_to: None,
                from: b,
                to: a.clone(),
                budget_grant: 0,
                idempotency_key: None,
                fingerprint: "fp2".into(),
                memory_paused: false,
                now_ms: now + 1000,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        assert_eq!(store.get_chain_remaining_for_session(&chain, &a).unwrap(), 3);
    }

    #[test]
    fn idempotent_retry_does_not_double_deduct_budget_or_credit() {
        let store = MeshStore::open_in_memory().unwrap();
        let a = addr("mac", ClientKind::Codex, "sess-a");
        let b = addr("win", ClientKind::Codex, "sess-b");
        let now = 1_798_173_600_000;

        let out1 = store
            .begin_outbound(OutboundBeginRequest {
                msg_id: uuid_str(),
                op_type: OpType::Send,
                caller: a.clone(),
                to: Some(b.clone()),
                to_host: "win".into(),
                reply_to: None,
                idempotency_key: Some("same-op".into()),
                fingerprint: "fp-same".into(),
                max_hops: 10,
                requested_grant: Some(2),
                proven_human_turn: true,
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        let chain = match out1 {
            OutboundBeginOutcome::Started { thread_chain_id, .. } => thread_chain_id,
            _ => panic!("expected started"),
        };
        // Remaining should be 10 - 1 - 2 = 7.
        assert_eq!(store.get_chain_remaining_for_session(&chain, &a).unwrap(), 7);

        // Retry with same idempotency_key + same fingerprint -> zero budget deduction!
        let out2 = store
            .begin_outbound(OutboundBeginRequest {
                msg_id: uuid_str(),
                op_type: OpType::Send,
                caller: a.clone(),
                to: Some(b),
                to_host: "win".into(),
                reply_to: None,
                idempotency_key: Some("same-op".into()),
                fingerprint: "fp-same".into(),
                max_hops: 10,
                requested_grant: Some(2),
                proven_human_turn: true,
                memory_paused: false,
                now_ms: now + 500,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        assert!(matches!(out2, OutboundBeginOutcome::IdempotentHit(_)));
        assert_eq!(store.get_chain_remaining_for_session(&chain, &a).unwrap(), 7);
    }

    #[test]
    fn start_session_exclusive_escrow_and_startup_recovery() {
        let store = MeshStore::open_in_memory().unwrap();
        let from = addr("win", ClientKind::Codex, "sess-w");
        let chain = uuid_str();
        let now = 1_798_173_600_000;

        // 1. Received start (crashes before dispatching) -> retired + refused.
        let m_recv = uuid_str();
        store
            .begin_inbound_start(InboundStartRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: m_recv.clone(),
                thread_chain_id: chain.clone(),
                from: from.clone(),
                target_host: "mac".into(),
                budget_grant: 4,
                idempotency_key: None,
                fingerprint: "fp-r".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();

        // 2. Dispatching start (crashes mid-spawn) -> frozen + uncertain.
        let m_disp = uuid_str();
        store
            .begin_inbound_start(InboundStartRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: m_disp.clone(),
                thread_chain_id: chain.clone(),
                from,
                target_host: "mac".into(),
                budget_grant: 3,
                idempotency_key: None,
                fingerprint: "fp-d".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        store.mark_inbound_dispatching("win", &m_disp, now + 10).unwrap();

        let rep = store.recover_on_startup(now + 1000).unwrap();
        assert_eq!(rep.inbound_received_to_refused, 1);
        assert_eq!(rep.pending_starts_retired, 1);
        assert_eq!(rep.inbound_dispatching_to_uncertain, 1);
        assert_eq!(rep.pending_starts_frozen, 1);

        assert_eq!(
            store.get_pending_start_budget_state(&m_recv).unwrap().as_deref(),
            Some("retired")
        );
        assert_eq!(
            store.get_pending_start_budget_state(&m_disp).unwrap().as_deref(),
            Some("frozen")
        );

        // Reconciliation later finds the real spawned session for frozen m_disp -> binds ONCE!
        let spawned = addr("mac", ClientKind::Antigravity, "conv-new-1");
        let rec = store
            .resolve_pending_start_bound("win", &m_disp, spawned.clone(), now + 2000)
            .unwrap();
        assert_eq!(rec.state, MessageState::Started);
        assert_eq!(
            store.get_chain_remaining_for_session(&chain, &spawned).unwrap(),
            3
        );
        // Second bind attempt fails (prevents double credit).
        assert!(store
            .resolve_pending_start_bound("win", &m_disp, spawned, now + 3000)
            .is_err());

        // P1-01 guard: retiring an already-bound escrow MUST fail and NOT overwrite `Started` with `Refused`!
        assert!(matches!(
            store.resolve_pending_start_retired("win", &m_disp, "late_err".into(), now + 3500),
            Err(StoreError::InvalidTransition(_))
        ));
        assert_eq!(
            store
                .get_receipt_for_peer(&m_disp, "win")
                .unwrap()
                .unwrap()
                .state,
            MessageState::Started
        );
    }

    #[test]
    fn p0_02_stale_pause_epoch_write_cannot_revert_newer_pause() {
        let store = MeshStore::open_in_memory().unwrap();
        let now = 1_798_173_600_000;

        // Advance to epoch 2 paused.
        store
            .persist_pause_state_bounded(true, 2, now, Duration::from_millis(500))
            .unwrap();
        assert_eq!(
            store.get_pause_state().unwrap(),
            PauseState {
                paused: true,
                pause_epoch: 2
            }
        );

        // Stale epoch-1 unpaused write MUST be rejected!
        let err = store
            .persist_pause_state_bounded(false, 1, now + 100, Duration::from_millis(500))
            .unwrap_err();
        assert!(matches!(err, StoreError::StalePauseEpoch));
        assert_eq!(
            store.get_pause_state().unwrap(),
            PauseState {
                paused: true,
                pause_epoch: 2
            }
        );
    }

    #[test]
    fn p1_02_bound_start_updates_outbound_target_so_reply_from_new_session_passes_acl() {
        let store = MeshStore::open_in_memory().unwrap();
        let caller = addr("mac", ClientKind::Codex, "mac-s1");
        let spawned = addr("win", ClientKind::Codex, "win-new-1");
        let now = 1_798_173_600_000;

        let start_id = uuid_str();
        let started = store
            .begin_outbound(OutboundBeginRequest {
                msg_id: start_id.clone(),
                op_type: OpType::StartSession,
                caller: caller.clone(),
                to: None,
                to_host: "win".into(),
                reply_to: None,
                idempotency_key: Some("k-start".into()),
                fingerprint: "fp-start".into(),
                max_hops: 10,
                requested_grant: Some(3),
                proven_human_turn: true,
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        let chain_id = match started {
            OutboundBeginOutcome::Started { thread_chain_id, .. } => thread_chain_id,
            _ => panic!("expected started"),
        };

        // Bind outbound record to confirmed newly created session address!
        store
            .update_outbound_state(
                &start_id,
                MessageState::Started,
                None,
                None,
                Some(spawned.clone()),
                now + 50,
            )
            .unwrap();

        // Reply from newly created session `win/codex/win-new-1` -> `mac/codex/mac-s1` MUST pass ACL!
        let rep = store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: uuid_str(),
                thread_chain_id: chain_id,
                reply_to: Some(start_id),
                from: spawned,
                to: caller,
                budget_grant: 2,
                idempotency_key: None,
                fingerprint: "fp-rep-from-new".into(),
                memory_paused: false,
                now_ms: now + 100,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        assert!(matches!(rep, InboundBeginOutcome::AcceptedNew { .. }));
    }

    #[test]
    fn r01_cancelled_timed_out_resume_write_never_commits_later() {
        let store = MeshStore::open_in_memory().unwrap();
        let now = 1_798_173_600_000;

        // Persist paused=true at epoch 1.
        assert_eq!(
            store.persist_pause_state_cancellable(true, 1, now, Duration::from_millis(500)),
            PausePersistOutcome::Persisted
        );

        // Stall writer longer than resume timeout so resume times out while still queued (`OP_PENDING`).
        store.inject_next_op_delay(Duration::from_millis(250));
        let out = store.persist_pause_state_cancellable(
            false,
            2,
            now + 10,
            Duration::from_millis(40),
        );
        assert_eq!(out, PausePersistOutcome::TimedOutNotExecuted);

        // Wait for the stalled writer to drain -> SQLite MUST STILL be paused=true, epoch=1!
        std::thread::sleep(Duration::from_millis(320));
        assert_eq!(
            store.get_pause_state().unwrap(),
            PauseState {
                paused: true,
                pause_epoch: 1
            }
        );
    }
}
