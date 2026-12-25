use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mesh_platform::{
    current_process_identity, ensure_private_dir, is_process_alive, publish_exclusive_hardlink,
    write_private_atomic, PlatformError, ProcessIdentity,
};
use mesh_protocol::{
    parse_canonical_uuid, validate_host_id, validate_session_id, ClientKind, MessageState,
    ReasonCode,
};
use mesh_store::{MeshStore, StoreError};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub const DEFAULT_LEASE_MS: i64 = 30_000;
pub const CORRUPT_SILENCE_MS: i64 = 60_000;

#[derive(Debug, Error)]
pub enum InboxError {
    #[error("inbox root must be on a local non-synced filesystem: {0}")]
    SyncedFilesystemForbidden(String),
    #[error("invalid client, host, or session id: {0}")]
    InvalidIdentifier(String),
    #[error("platform error: {0}")]
    Platform(#[from] PlatformError),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxMessageFile {
    /// Authenticated peer host for exact composite PK `(from_host, msg_id)` ledger lookup (P0-01).
    pub from_host: String,
    pub msg_id: String,
    pub client: ClientKind,
    pub session_id: String,
    pub framed_prompt: String,
    pub delivery: String,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    #[serde(default)]
    pub pause_epoch: Option<u64>,
}

/// Presence file written by Claude Code 2.1+ sandboxed `hooks/register.ts` via `$.fs.write`
/// into `~/.agent-mesh/inbox/claude/_presence/<session_id>.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaudeFilePresence {
    pub host_instance_id: String,
    pub session_id: String,
    #[serde(default)]
    pub ended: bool,
    #[serde(default)]
    pub client_version: Option<String>,
    #[serde(default)]
    pub state: Option<mesh_protocol::SessionState>,
    #[serde(default)]
    pub project_key: Option<String>,
    #[serde(default)]
    pub superseded_session_ids: Vec<String>,
    #[serde(default)]
    pub updated_at_ms: i64,
}

/// Watch event file written by Claude Code 2.1+ sandboxed `hooks/register.ts` via `$.fs.write`
/// into `~/.agent-mesh/inbox/claude/_events/<id>.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaudeFileWatchEvent {
    pub action: String,
    pub session_id: String,
    #[serde(default)]
    pub turn_id: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub interactive_surface: Option<bool>,
    #[serde(default)]
    pub event_ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveLockFile {
    pub claim_id: String,
    pub from_host: String,
    pub msg_id: String,
    pub holder: ProcessIdentity,
    pub lease_expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimFile {
    pub claim_id: String,
    pub from_host: String,
    pub msg_id: String,
    pub holder: ProcessIdentity,
    pub untaken: bool,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchingFile {
    pub claim_id: String,
    pub from_host: String,
    pub msg_id: String,
    pub permit_id: String,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultFile {
    pub from_host: String,
    pub msg_id: String,
    pub permit_id: Option<String>,
    pub claim_id: String,
    pub state: MessageState,
    pub reason: Option<String>,
    pub turn_id: Option<String>,
    pub finished_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxHealth {
    Healthy,
    Active,
    Stalled(ReasonCode),
    Corrupt(ReasonCode),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryOutcome {
    pub health: InboxHealth,
    pub phase_a_reconciled: usize,
    pub unblocked_dead_active: bool,
    pub quarantined_corrupt: usize,
    pub marked_uncertain: Vec<String>,
    pub marked_refused: Vec<String>,
}

/// Validates that the inbox root is not inside a known cloud/sync directory.
pub fn validate_local_inbox_root(root: &Path) -> Result<(), InboxError> {
    let lower = root.to_string_lossy().to_ascii_lowercase();
    const FORBIDDEN_SYNC_MARKERS: [&str; 6] = [
        "mobile documents",
        "icloud",
        "dropbox",
        "onedrive",
        "google drive",
        "syncthing",
    ];
    for marker in FORBIDDEN_SYNC_MARKERS {
        if lower.contains(marker) {
            return Err(InboxError::SyncedFilesystemForbidden(marker.into()));
        }
    }
    ensure_private_dir(root)?;
    Ok(())
}

/// Executable generic local file mailbox engine (§5.3) shared by Claude Code, dsh, and OpenCode >= 2.1.
#[derive(Clone)]
pub struct InboxEngine {
    root: PathBuf,
}

impl InboxEngine {
    pub fn new(root: PathBuf) -> Result<Self, InboxError> {
        validate_local_inbox_root(&root)?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn session_dir(&self, client: ClientKind, session_id: &str) -> Result<PathBuf, InboxError> {
        validate_session_id(session_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.root.join(client.as_str()).join(session_id);
        ensure_private_dir(&dir)?;
        Ok(dir)
    }

    fn active_file_name(session_id: &str) -> String {
        format!("{session_id}.active")
    }

    /// Publishes an inbox payload `<msg_id>.json` using strict canonical UUID + host validation.
    pub fn publish_message(&self, msg: &InboxMessageFile) -> Result<PathBuf, InboxError> {
        validate_host_id(&msg.from_host)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        parse_canonical_uuid(&msg.msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(msg.client, &msg.session_id)?;
        let path = dir.join(format!("{}.json", msg.msg_id));
        let bytes = serde_json::to_vec(msg)?;
        write_private_atomic(&path, &bytes)?;
        Ok(path)
    }

    /// Lists pending `<uuid>.json` messages ordered strictly by `(created_at_ms, msg_id)` FIFO.
    /// Excludes any message that already has a durable `<msg_id>.result.json` (P0-01).
    pub fn list_pending_messages(
        &self,
        client: ClientKind,
        session_id: &str,
    ) -> Result<Vec<InboxMessageFile>, InboxError> {
        let dir = self.session_dir(client, session_id)?;
        let mut items = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            if !name.ends_with(".json") || name.ends_with(".result.json") {
                continue;
            }
            let stem = &name[..name.len() - 5];
            if parse_canonical_uuid(stem).is_err() {
                continue;
            }
            if dir.join(format!("{stem}.result.json")).exists() {
                continue;
            }
            let raw = match std::fs::read_to_string(entry.path()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            if let Ok(parsed) = serde_json::from_str::<InboxMessageFile>(&raw) {
                if parsed.msg_id == stem && validate_host_id(&parsed.from_host).is_ok() {
                    items.push(parsed);
                }
            }
        }
        items.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.msg_id.cmp(&b.msg_id))
        });
        Ok(items)
    }

    /// Executes one full plugin-side FIFO claim -> PauseGate permit -> authoritative composite-PK
    /// `(from_host, msg_id)` SQLite `received -> dispatching` transition -> `.dispatching` ->
    /// host call -> `.result.json` -> SQLite reconcile -> `claim_id`-checked `.active` release.
    pub fn claim_and_dispatch_next<F>(
        &self,
        client: ClientKind,
        session_id: &str,
        store: &MeshStore,
        pause_gate: &crate::PauseGate,
        connection_id: Option<String>,
        expected_pause_epoch: Option<u64>,
        now_ms: i64,
        host_dispatch: F,
    ) -> Result<Option<ResultFile>, InboxError>
    where
        F: FnOnce(&InboxMessageFile, &str) -> (MessageState, Option<String>, Option<String>),
    {
        let pending = self.list_pending_messages(client, session_id)?;
        let dir = self.session_dir(client, session_id)?;

        // Select first FIFO message authoritatively `received` under exact composite PK `(from_host, msg_id)`.
        let mut selected = None;
        for candidate in pending {
            if store.is_inbound_dispatchable(&candidate.from_host, &candidate.msg_id)? {
                selected = Some(candidate);
                break;
            } else {
                let _ = remove_file_with_retry(&dir.join(format!("{}.json", candidate.msg_id)));
            }
        }
        let Some(msg) = selected else {
            return Ok(None);
        };

        let claim_id = Uuid::new_v4().hyphenated().to_string();
        let holder = current_process_identity();

        // Step 1a: Atomic hardlink `<session_id>.active`.
        let active_name = Self::active_file_name(session_id);
        let active = ActiveLockFile {
            claim_id: claim_id.clone(),
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            holder: holder.clone(),
            lease_expires_at_ms: now_ms + DEFAULT_LEASE_MS,
        };
        if !publish_exclusive_hardlink(&dir, &active_name, &serde_json::to_vec(&active)?)? {
            return Ok(None);
        }

        // Step 1b: Atomic hardlink `<msg_id>.claim`.
        let claim_name = format!("{}.claim", msg.msg_id);
        let claim_path = dir.join(&claim_name);
        let claim = ClaimFile {
            claim_id: claim_id.clone(),
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            holder,
            untaken: false,
            created_at_ms: now_ms,
        };
        if !publish_exclusive_hardlink(&dir, &claim_name, &serde_json::to_vec(&claim)?)? {
            let _ = self.release_active_if_owner(&dir, &active_name, &claim_id);
            return Ok(None);
        }

        // Expiry check before permit acquisition.
        if now_ms >= msg.expires_at_ms {
            let res = ResultFile {
                from_host: msg.from_host.clone(),
                msg_id: msg.msg_id.clone(),
                permit_id: None,
                claim_id: claim_id.clone(),
                state: MessageState::Expired,
                reason: Some("expired_before_dispatch".into()),
                turn_id: None,
                finished_at_ms: now_ms,
            };
            self.finish_dispatch(
                &dir,
                &active_name,
                &msg.from_host,
                &msg.msg_id,
                &claim_id,
                None,
                &res,
                store,
                pause_gate,
            )?;
            return Ok(Some(res));
        }

        // Step 2: Acquire PauseGate permit (Fail-Closed if paused, shutting down, or epoch mismatch).
        let permit = match pause_gate.acquire_dispatch_permit(
            &msg.msg_id,
            connection_id,
            expected_pause_epoch,
        ) {
            Ok(p) => p,
            Err(e) => {
                let res = ResultFile {
                    from_host: msg.from_host.clone(),
                    msg_id: msg.msg_id.clone(),
                    permit_id: None,
                    claim_id: claim_id.clone(),
                    state: MessageState::Refused,
                    reason: Some(format!("permit_denied:{e}")),
                    turn_id: None,
                    finished_at_ms: now_ms,
                };
                self.finish_dispatch(
                    &dir,
                    &active_name,
                    &msg.from_host,
                    &msg.msg_id,
                    &claim_id,
                    None,
                    &res,
                    store,
                    pause_gate,
                )?;
                return Ok(Some(res));
            }
        };

        // Step 3a (P0-01): Require authoritative composite-PK `(from_host, msg_id)` transition BEFORE host call!
        let transitioned = match store.try_transition_inbound_to_dispatching(
            &msg.from_host,
            &msg.msg_id,
            now_ms,
        ) {
            Ok(ok) => ok,
            Err(e) => {
                // R-03: Only release `.active` after `.claim` is confirmed deleted so FIFO is never stranded!
                pause_gate.report_dispatch_result(&permit.permit_id);
                if remove_file_with_retry(&claim_path).is_ok() {
                    let _ = self.release_active_if_owner(&dir, &active_name, &claim_id);
                }
                return Err(InboxError::Store(e));
            }
        };
        if !transitioned {
            // Message is already `uncertain`, `refused`, or confirmed terminal: NEVER invoke host!
            pause_gate.report_dispatch_result(&permit.permit_id);
            let _ = remove_file_with_retry(&dir.join(format!("{}.json", msg.msg_id)));
            let _ = remove_file_with_retry(&claim_path);
            let _ = self.release_active_if_owner(&dir, &active_name, &claim_id);
            return Ok(None);
        }

        // Step 3b: Atomically write `<msg_id>.dispatching` BEFORE invoking host, then mark `InHost`.
        let disp = DispatchingFile {
            claim_id: claim_id.clone(),
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            permit_id: permit.permit_id.clone(),
            started_at_ms: now_ms,
        };
        write_private_atomic(
            &dir.join(format!("{}.dispatching", msg.msg_id)),
            &serde_json::to_vec(&disp)?,
        )?;
        pause_gate.report_dispatch_entered(&permit.permit_id);

        // Invoke host callback.
        let (state, reason, turn_id) = host_dispatch(&msg, &permit.permit_id);

        // Step 4: Write `.result.json` -> reconcile exact `(from_host, msg_id)` (propagating NotFound/errors!) ->
        // release permit -> unlink `.active`.
        let res = ResultFile {
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            permit_id: Some(permit.permit_id.clone()),
            claim_id: claim_id.clone(),
            state,
            reason,
            turn_id,
            finished_at_ms: now_ms,
        };
        self.finish_dispatch(
            &dir,
            &active_name,
            &msg.from_host,
            &msg.msg_id,
            &claim_id,
            Some(&permit.permit_id),
            &res,
            store,
            pause_gate,
        )?;
        Ok(Some(res))
    }

    fn finish_dispatch(
        &self,
        dir: &Path,
        active_name: &str,
        from_host: &str,
        msg_id: &str,
        claim_id: &str,
        permit_id: Option<&str>,
        res: &ResultFile,
        store: &MeshStore,
        pause_gate: &crate::PauseGate,
    ) -> Result<(), InboxError> {
        // Durable `.result.json` written FIRST so Phase A can always recover even if SQLite fails.
        write_private_atomic(
            &dir.join(format!("{msg_id}.result.json")),
            &serde_json::to_vec(res)?,
        )?;
        // P1-05: Strict composite-PK reconciliation — returns `Err(StoreError::NotFound)` if ledger row missing!
        store.reconcile_inbound_monotonic(
            from_host,
            msg_id,
            res.state,
            res.reason.clone(),
            res.turn_id.clone(),
            res.finished_at_ms,
        )?;
        if let Some(pid) = permit_id {
            pause_gate.report_dispatch_result(pid);
        }
        // Delete payload before releasing active lock.
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.json")));
        let _ = self.release_active_if_owner(dir, active_name, claim_id);
        Ok(())
    }

    /// Verifies `.active` still carries our `claim_id` before unlinking.
    pub fn release_active_if_owner(
        &self,
        dir: &Path,
        active_name: &str,
        expected_claim_id: &str,
    ) -> Result<bool, InboxError> {
        let active_path = dir.join(active_name);
        let raw = match std::fs::read_to_string(&active_path) {
            Ok(r) => r,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(InboxError::Io(e)),
        };
        let parsed: ActiveLockFile = match serde_json::from_str(&raw) {
            Ok(p) => p,
            Err(_) => return Ok(false),
        };
        if parsed.claim_id != expected_claim_id {
            return Ok(false);
        }
        remove_file_with_retry(&active_path)?;
        Ok(true)
    }

    /// Helper: tries to read `from_host` from sibling `<msg_id>.json` if a lock file was corrupted.
    fn recover_from_host_for_msg(dir: &Path, msg_id: &str) -> Option<String> {
        let raw = std::fs::read_to_string(dir.join(format!("{msg_id}.json"))).ok()?;
        let parsed: InboxMessageFile = serde_json::from_str(&raw).ok()?;
        if parsed.msg_id == msg_id && validate_host_id(&parsed.from_host).is_ok() {
            Some(parsed.from_host)
        } else {
            None
        }
    }

    /// Two-Phase Strictly Mutually-Exclusive Recovery (§5.3):
    /// - Phase A: Always monotonically reconcile ALL valid confirmed-terminal `.result.json` into SQLite FIRST.
    /// - Phase B: Top-down mutually-exclusive decision tree (`B0` -> `B1` -> `B2a` -> `B2b` -> `B2c` -> `B2d`).
    pub fn recover_session_inbox(
        &self,
        client: ClientKind,
        session_id: &str,
        store: &MeshStore,
        any_live_client_plugin: bool,
        now_ms: i64,
    ) -> Result<RecoveryOutcome, InboxError> {
        let dir = self.session_dir(client, session_id)?;
        let mut outcome = RecoveryOutcome {
            health: InboxHealth::Healthy,
            phase_a_reconciled: 0,
            unblocked_dead_active: false,
            quarantined_corrupt: 0,
            marked_uncertain: Vec::new(),
            marked_refused: Vec::new(),
        };

        // ------------------------------------------------------------
        // PHASE A: Reliable terminal `.result.json` monotonic sync FIRST
        // ------------------------------------------------------------
        let mut phase_a_confirmed: HashSet<(String, String)> = HashSet::new();
        let mut phase_a_confirmed_msg_ids: HashSet<String> = HashSet::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            if !name.ends_with(".result.json") {
                continue;
            }
            let stem = &name[..name.len() - ".result.json".len()];
            if parse_canonical_uuid(stem).is_err() {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(entry.path()) else {
                continue;
            };
            let Ok(rf) = serde_json::from_str::<ResultFile>(&raw) else {
                continue;
            };
            if rf.msg_id != stem || validate_host_id(&rf.from_host).is_err() {
                continue;
            }
            if rf.state.is_confirmed_terminal() {
                match store.reconcile_inbound_monotonic(
                    &rf.from_host,
                    &rf.msg_id,
                    rf.state,
                    rf.reason.clone(),
                    rf.turn_id.clone(),
                    rf.finished_at_ms.max(now_ms),
                ) {
                    Ok(_) => {
                        phase_a_confirmed.insert((rf.from_host.clone(), rf.msg_id.clone()));
                        phase_a_confirmed_msg_ids.insert(rf.msg_id.clone());
                        outcome.phase_a_reconciled += 1;
                    }
                    // Ledger row already pruned after 7-day retention: prune stale `.result.json` cleanly
                    // instead of aborting daemon startup!
                    Err(StoreError::NotFound) => {
                        phase_a_confirmed.insert((rf.from_host.clone(), rf.msg_id.clone()));
                        phase_a_confirmed_msg_ids.insert(rf.msg_id.clone());
                        let _ = remove_file_with_retry(&entry.path());
                        let _ = remove_file_with_retry(&dir.join(format!("{}.json", rf.msg_id)));
                    }
                    Err(e) => return Err(InboxError::Store(e)),
                }
            }
        }

        // ------------------------------------------------------------
        // PHASE B: Mutually-exclusive lock & queue decision tree
        // ------------------------------------------------------------
        let active_name = Self::active_file_name(session_id);
        let active_path = dir.join(&active_name);

        // Inspect all `.claim` files for corruption (`B0`).
        let mut corrupt_files: Vec<(PathBuf, Option<String>)> = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            if !name.ends_with(".claim") {
                continue;
            }
            let stem = &name[..name.len() - ".claim".len()];
            if parse_canonical_uuid(stem).is_err() {
                continue;
            }
            let valid = std::fs::read_to_string(entry.path())
                .ok()
                .and_then(|s| serde_json::from_str::<ClaimFile>(&s).ok())
                .map(|c| c.msg_id == stem && validate_host_id(&c.from_host).is_ok())
                .unwrap_or(false);
            if !valid {
                corrupt_files.push((entry.path(), Some(stem.to_owned())));
            }
        }

        // Inspect `.active` if present.
        let active_state = if active_path.exists() {
            match std::fs::read_to_string(&active_path)
                .ok()
                .and_then(|s| serde_json::from_str::<ActiveLockFile>(&s).ok())
                .filter(|a| {
                    parse_canonical_uuid(&a.msg_id).is_ok()
                        && validate_host_id(&a.from_host).is_ok()
                        && !a.claim_id.is_empty()
                }) {
                Some(valid) => Some(Ok(valid)),
                None => {
                    corrupt_files.push((active_path.clone(), None));
                    Some(Err(()))
                }
            }
        } else {
            None
        };

        // B0: Corrupt `.claim` or `.active` lock detected.
        if !corrupt_files.is_empty() {
            for (_, maybe_msg) in &corrupt_files {
                if let Some(mid) = maybe_msg {
                    // NEVER downgrade a Phase A confirmed terminal!
                    if !phase_a_confirmed_msg_ids.contains(mid) {
                        let maybe_host = Self::recover_from_host_for_msg(&dir, mid);
                        if let Some(ref fh) = maybe_host {
                            match store.reconcile_inbound_monotonic(
                                fh,
                                mid,
                                MessageState::Uncertain,
                                Some("inbox_corrupt_lock".into()),
                                None,
                                now_ms,
                            ) {
                                Ok(_) | Err(StoreError::NotFound) => {}
                                Err(e) => return Err(InboxError::Store(e)),
                            }
                        } else {
                            // P0-01: Reconcile ALL hosts matching `msg_id`, never an arbitrary single row!
                            let _ = store.reconcile_all_inbound_by_msg_id_monotonic(
                                mid,
                                MessageState::Uncertain,
                                Some("inbox_corrupt_lock".into()),
                                None,
                                now_ms,
                            )?;
                        }
                        let rf = ResultFile {
                            from_host: maybe_host.unwrap_or_else(|| "unknown".into()),
                            msg_id: mid.clone(),
                            permit_id: None,
                            claim_id: "corrupt".into(),
                            state: MessageState::Uncertain,
                            reason: Some("inbox_corrupt_lock".into()),
                            turn_id: None,
                            finished_at_ms: now_ms,
                        };
                        let _ = write_private_atomic(
                            &dir.join(format!("{mid}.result.json")),
                            &serde_json::to_vec(&rf)?,
                        );
                        let _ = remove_file_with_retry(&dir.join(format!("{mid}.json")));
                        outcome.marked_uncertain.push(mid.clone());
                    } else {
                        let _ = remove_file_with_retry(&dir.join(format!("{mid}.json")));
                    }
                }
            }

            let all_silent = !any_live_client_plugin
                && corrupt_files
                    .iter()
                    .all(|(p, _)| file_age_ms(p, now_ms).unwrap_or(0) >= CORRUPT_SILENCE_MS);
            if all_silent {
                let quarantine = dir.join(".corrupt");
                ensure_private_dir(&quarantine)?;
                for (path, _) in &corrupt_files {
                    if let Some(name) = path.file_name() {
                        let dest =
                            quarantine.join(format!("{}.{}", now_ms, name.to_string_lossy()));
                        if std::fs::rename(path, &dest).is_ok() {
                            outcome.quarantined_corrupt += 1;
                        }
                    }
                }
                if outcome.quarantined_corrupt == corrupt_files.len() {
                    outcome.health = InboxHealth::Healthy;
                } else {
                    outcome.health = InboxHealth::Corrupt(ReasonCode::InboxCorrupt);
                }
            } else {
                outcome.health = InboxHealth::Corrupt(ReasonCode::InboxCorrupt);
            }
            return Ok(outcome);
        }

        let Some(Ok(active)) = active_state else {
            // Recover orphan `.dispatching` files left by crashed sandboxed Claude file-channel sessions
            // (which cannot hold OS PID `.active` locks) when no live plugin is active!
            if !any_live_client_plugin {
                for entry in std::fs::read_dir(&dir)? {
                    let entry = entry?;
                    let fname = entry.file_name();
                    let Some(name) = fname.to_str() else {
                        continue;
                    };
                    let Some(mid) = name.strip_suffix(".dispatching") else {
                        continue;
                    };
                    if parse_canonical_uuid(mid).is_err() || phase_a_confirmed_msg_ids.contains(mid)
                    {
                        continue;
                    }
                    let res_path = dir.join(format!("{mid}.result.json"));
                    if res_path.exists() {
                        continue;
                    }
                    let disp_opt: Option<DispatchingFile> = std::fs::read_to_string(entry.path())
                        .ok()
                        .and_then(|s| serde_json::from_str(&s).ok());
                    let fh_opt = disp_opt
                        .as_ref()
                        .map(|d| d.from_host.clone())
                        .filter(|h| validate_host_id(h).is_ok())
                        .or_else(|| Self::recover_from_host_for_msg(&dir, mid));
                    if let Some(fh) = fh_opt {
                        let rf = ResultFile {
                            from_host: fh.clone(),
                            msg_id: mid.to_owned(),
                            permit_id: disp_opt.as_ref().map(|d| d.permit_id.clone()),
                            claim_id: disp_opt
                                .as_ref()
                                .map(|d| d.claim_id.clone())
                                .unwrap_or_else(|| "claude-file".into()),
                            state: MessageState::Uncertain,
                            reason: Some("file_channel_crashed_during_dispatch".into()),
                            turn_id: None,
                            finished_at_ms: now_ms,
                        };
                        match store.reconcile_inbound_monotonic(
                            &fh,
                            mid,
                            MessageState::Uncertain,
                            rf.reason.clone(),
                            None,
                            now_ms,
                        ) {
                            Ok(_) | Err(StoreError::NotFound) => {}
                            Err(e) => return Err(InboxError::Store(e)),
                        }
                        let _ = write_private_atomic(&res_path, &serde_json::to_vec(&rf)?);
                        let _ = remove_file_with_retry(&entry.path());
                        let _ = remove_file_with_retry(&dir.join(format!("{mid}.json")));
                        outcome.marked_uncertain.push(mid.to_owned());
                    }
                }
            }
            return Ok(outcome);
        };

        // B1: Holder process is STILL ALIVE -> NEVER auto-unlink `.active`!
        if is_process_alive(&active.holder) {
            if now_ms > active.lease_expires_at_ms {
                outcome.health = InboxHealth::Stalled(ReasonCode::PluginStalled);
            } else {
                outcome.health = InboxHealth::Active;
            }
            return Ok(outcome);
        }

        // Holder process is DEAD -> B2a / B2b / B2c / B2d mutually exclusive!
        let fh = &active.from_host;
        let mid = &active.msg_id;
        let payload_path = dir.join(format!("{mid}.json"));
        let claim_path = dir.join(format!("{mid}.claim"));
        let disp_path = dir.join(format!("{mid}.dispatching"));
        let res_path = dir.join(format!("{mid}.result.json"));

        if phase_a_confirmed.contains(&(fh.clone(), mid.clone())) {
            // B2a: Holder dead + Phase A confirmed terminal -> unlink `.active`, cleanup payload.
            remove_file_with_retry(&active_path)?;
            let _ = remove_file_with_retry(&payload_path);
            let _ = remove_file_with_retry(&disp_path);
            let _ = remove_file_with_retry(&claim_path);
            outcome.unblocked_dead_active = true;
            outcome.health = InboxHealth::Healthy;
        } else if disp_path.exists() {
            // B2b: Holder dead + `.dispatching` present + no terminal -> MUST mark Uncertain (NEVER redispatch).
            let rf = ResultFile {
                from_host: fh.clone(),
                msg_id: mid.clone(),
                permit_id: None,
                claim_id: active.claim_id.clone(),
                state: MessageState::Uncertain,
                reason: Some("claimer_crashed_during_dispatch".into()),
                turn_id: None,
                finished_at_ms: now_ms,
            };
            store.reconcile_inbound_monotonic(
                fh,
                mid,
                MessageState::Uncertain,
                rf.reason.clone(),
                None,
                now_ms,
            )?;
            write_private_atomic(&res_path, &serde_json::to_vec(&rf)?)?;
            remove_file_with_retry(&active_path)?;
            let _ = remove_file_with_retry(&payload_path);
            let _ = remove_file_with_retry(&disp_path);
            outcome.marked_uncertain.push(mid.clone());
            outcome.unblocked_dead_active = true;
            outcome.health = InboxHealth::Healthy;
        } else if claim_path.exists() {
            // B2c: Holder dead + `.claim` only (no `.dispatching`, no terminal) -> provably pre-dispatch -> Refused.
            let rf = ResultFile {
                from_host: fh.clone(),
                msg_id: mid.clone(),
                permit_id: None,
                claim_id: active.claim_id.clone(),
                state: MessageState::Refused,
                reason: Some("claimer_crashed_before_dispatch".into()),
                turn_id: None,
                finished_at_ms: now_ms,
            };
            store.reconcile_inbound_monotonic(
                fh,
                mid,
                MessageState::Refused,
                rf.reason.clone(),
                None,
                now_ms,
            )?;
            write_private_atomic(&res_path, &serde_json::to_vec(&rf)?)?;
            remove_file_with_retry(&active_path)?;
            let _ = remove_file_with_retry(&payload_path);
            let _ = remove_file_with_retry(&claim_path);
            outcome.marked_refused.push(mid.clone());
            outcome.unblocked_dead_active = true;
            outcome.health = InboxHealth::Healthy;
        } else {
            // B2d: Holder dead + orphan `.active` without `.claim`.
            remove_file_with_retry(&active_path)?;
            outcome.unblocked_dead_active = true;
            outcome.health = InboxHealth::Healthy;
        }

        Ok(outcome)
    }

    /// Scans and recovers every client/session inbox under `root` (MUST run BEFORE `store.recover_on_startup`).
    pub fn recover_all_inboxes(
        &self,
        store: &MeshStore,
        any_live_client_plugin: bool,
        now_ms: i64,
    ) -> Result<Vec<(ClientKind, String, RecoveryOutcome)>, InboxError> {
        let mut results = Vec::new();
        for (client, s_name) in self.enumerate_sessions()? {
            let out = self.recover_session_inbox(
                client,
                &s_name,
                store,
                any_live_client_plugin,
                now_ms,
            )?;
            results.push((client, s_name, out));
        }
        Ok(results)
    }

    /// Sweeps expired pending messages across all session inboxes (P1-12).
    pub fn sweep_all_expired(
        &self,
        store: &MeshStore,
        now_ms: i64,
    ) -> Result<usize, InboxError> {
        let mut total = 0;
        for (client, s_name) in self.enumerate_sessions()? {
            total += self.sweep_expired_messages(client, &s_name, store, now_ms)?;
        }
        Ok(total)
    }

    fn enumerate_sessions(&self) -> Result<Vec<(ClientKind, String)>, InboxError> {
        let mut out = Vec::new();
        for client_entry in std::fs::read_dir(&self.root)? {
            let client_entry = client_entry?;
            if !client_entry.file_type()?.is_dir() {
                continue;
            }
            let Some(c_name) = client_entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Ok(client) = ClientKind::parse(&c_name) else {
                continue;
            };
            for sess_entry in std::fs::read_dir(client_entry.path())? {
                let sess_entry = sess_entry?;
                if !sess_entry.file_type()?.is_dir() {
                    continue;
                }
                let Some(s_name) = sess_entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if s_name.starts_with('_') || validate_session_id(&s_name).is_err() {
                    continue;
                }
                out.push((client, s_name));
            }
        }
        Ok(out)
    }

    /// Read-only inspection of a session inbox's current health (`Healthy`/`Active`/`Stalled`/`Corrupt`)
    /// without mutating files. Used by `MailboxPluginAdapter` for accurate capability reporting.
    pub fn inspect_session_health(
        &self,
        client: ClientKind,
        session_id: &str,
        now_ms: i64,
    ) -> InboxHealth {
        if validate_session_id(session_id).is_err() {
            return InboxHealth::Healthy;
        }
        let dir = self.root.join(client.as_str()).join(session_id);
        if !dir.is_dir() {
            return InboxHealth::Healthy;
        }
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let fname = entry.file_name();
                let Some(name) = fname.to_str() else {
                    continue;
                };
                if let Some(stem) = name.strip_suffix(".claim") {
                    if parse_canonical_uuid(stem).is_ok() {
                        let valid = std::fs::read_to_string(entry.path())
                            .ok()
                            .and_then(|s| serde_json::from_str::<ClaimFile>(&s).ok())
                            .map(|c| c.msg_id == stem && validate_host_id(&c.from_host).is_ok())
                            .unwrap_or(false);
                        if !valid {
                            return InboxHealth::Corrupt(ReasonCode::InboxCorrupt);
                        }
                    }
                }
            }
        }
        let active_path = dir.join(Self::active_file_name(session_id));
        if !active_path.exists() {
            return InboxHealth::Healthy;
        }
        let parsed = std::fs::read_to_string(&active_path)
            .ok()
            .and_then(|s| serde_json::from_str::<ActiveLockFile>(&s).ok())
            .filter(|a| {
                parse_canonical_uuid(&a.msg_id).is_ok()
                    && validate_host_id(&a.from_host).is_ok()
                    && !a.claim_id.is_empty()
            });
        match parsed {
            None => InboxHealth::Corrupt(ReasonCode::InboxCorrupt),
            Some(active) => {
                if is_process_alive(&active.holder) {
                    if now_ms > active.lease_expires_at_ms {
                        InboxHealth::Stalled(ReasonCode::PluginStalled)
                    } else {
                        InboxHealth::Active
                    }
                } else {
                    InboxHealth::Healthy
                }
            }
        }
    }

    /// Atomically withdraws an unclaimed message on claim timeout by winning `<msg_id>.claim`
    /// (`untaken = true`) via hardlink before deleting `<msg_id>.json`. Returns `true` ONLY if
    /// the daemon won the claim (proving no plugin ever claimed it); returns `false` if a plugin
    /// already claimed or dispatched it!
    pub fn try_claim_untaken(
        &self,
        client: ClientKind,
        session_id: &str,
        from_host: &str,
        msg_id: &str,
        now_ms: i64,
    ) -> Result<bool, InboxError> {
        validate_host_id(from_host)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        parse_canonical_uuid(msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        let claim_name = format!("{msg_id}.claim");
        let claim = ClaimFile {
            claim_id: Uuid::new_v4().hyphenated().to_string(),
            from_host: from_host.to_owned(),
            msg_id: msg_id.to_owned(),
            holder: current_process_identity(),
            untaken: true,
            created_at_ms: now_ms,
        };
        if publish_exclusive_hardlink(&dir, &claim_name, &serde_json::to_vec(&claim)?)? {
            let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.json")));
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Plugin-side Step 1: atomically claims the oldest unclaimed FIFO pending message in
    /// `inbox/<client>/<session_id>/` by hardlinking `<session_id>.active` (recording the JS host
    /// process's real `ProcessIdentity`) and `<msg_id>.claim`. Skips messages that already have a
    /// `.claim` file (e.g. untaken withdrawal whose `.json` delete hit a transient Windows sharing lock, P2).
    pub fn claim_next_for_external_plugin(
        &self,
        client: ClientKind,
        session_id: &str,
        holder: ProcessIdentity,
        now_ms: i64,
    ) -> Result<Option<(String, InboxMessageFile)>, InboxError> {
        let pending = self.list_pending_messages(client, session_id)?;
        let dir = self.session_dir(client, session_id)?;
        let Some(msg) = pending
            .into_iter()
            .find(|m| !dir.join(format!("{}.claim", m.msg_id)).exists())
        else {
            return Ok(None);
        };
        let claim_id = Uuid::new_v4().hyphenated().to_string();
        let active_name = Self::active_file_name(session_id);
        let active = ActiveLockFile {
            claim_id: claim_id.clone(),
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            holder: holder.clone(),
            lease_expires_at_ms: now_ms + DEFAULT_LEASE_MS,
        };
        if !publish_exclusive_hardlink(&dir, &active_name, &serde_json::to_vec(&active)?)? {
            return Ok(None);
        }
        let claim_name = format!("{}.claim", msg.msg_id);
        let claim = ClaimFile {
            claim_id: claim_id.clone(),
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            holder,
            untaken: false,
            created_at_ms: now_ms,
        };
        if !publish_exclusive_hardlink(&dir, &claim_name, &serde_json::to_vec(&claim)?)? {
            let _ = self.release_active_if_owner(&dir, &active_name, &claim_id);
            return Ok(None);
        }
        Ok(Some((claim_id, msg)))
    }

    /// Plugin-side Step 2: atomically writes `<msg_id>.dispatching` after permit grant and BEFORE host API call.
    pub fn write_external_dispatching(
        &self,
        client: ClientKind,
        session_id: &str,
        claim_id: &str,
        from_host: &str,
        msg_id: &str,
        permit_id: &str,
        now_ms: i64,
    ) -> Result<(), InboxError> {
        validate_host_id(from_host)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        parse_canonical_uuid(msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        let disp = DispatchingFile {
            claim_id: claim_id.to_owned(),
            from_host: from_host.to_owned(),
            msg_id: msg_id.to_owned(),
            permit_id: permit_id.to_owned(),
            started_at_ms: now_ms,
        };
        write_private_atomic(
            &dir.join(format!("{msg_id}.dispatching")),
            &serde_json::to_vec(&disp)?,
        )?;
        Ok(())
    }

    /// Plugin-side Step 3a: writes durable `<msg_id>.result.json` FIRST (`fsync`) before IPC report (§5.3).
    pub fn write_external_result_only(
        &self,
        client: ClientKind,
        session_id: &str,
        res: &ResultFile,
    ) -> Result<(), InboxError> {
        validate_host_id(&res.from_host)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        parse_canonical_uuid(&res.msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        write_private_atomic(
            &dir.join(format!("{}.result.json", res.msg_id)),
            &serde_json::to_vec(res)?,
        )?;
        Ok(())
    }

    /// Plugin-side Step 3b: removes payload/dispatching/claim files and unlinks `<session_id>.active`
    /// ONLY if its stored `claim_id` still matches `expected_claim_id` (§5.3).
    pub fn cleanup_external_after_result(
        &self,
        client: ClientKind,
        session_id: &str,
        msg_id: &str,
        expected_claim_id: &str,
    ) -> Result<bool, InboxError> {
        parse_canonical_uuid(msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.json")));
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.dispatching")));
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.claim")));
        let active_name = Self::active_file_name(session_id);
        self.release_active_if_owner(&dir, &active_name, expected_claim_id)
    }

    /// Removes `<msg_id>.result.json` ONLY AFTER the daemon has durably acknowledged
    /// `report_dispatch_result` into SQLite so completed result files do not accumulate unbounded.
    pub fn remove_external_result_after_sync(
        &self,
        client: ClientKind,
        session_id: &str,
        msg_id: &str,
    ) -> Result<(), InboxError> {
        parse_canonical_uuid(msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.result.json")));
        Ok(())
    }

    /// Pre-creates `0700` file-channel folders for Claude Code 2.1+ sandboxed `hooks/register.ts`.
    pub fn ensure_claude_file_channel_dirs(&self) -> Result<(), InboxError> {
        let base = self.root.join("claude");
        ensure_private_dir(&base)?;
        ensure_private_dir(&base.join("_presence"))?;
        ensure_private_dir(&base.join("_events"))?;
        Ok(())
    }

    /// Reads bounded, non-symlink presence files written by Claude Code 2.1+ sandboxed `register.ts`.
    pub fn read_claude_presence_files(&self, now_ms: i64) -> Vec<ClaudeFilePresence> {
        let dir = self.root.join("claude").join("_presence");
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 64 * 1024 {
                continue;
            }
            if let Ok(raw) = std::fs::read_to_string(&path) {
                if let Ok(rec) = serde_json::from_str::<ClaudeFilePresence>(&raw) {
                    if validate_session_id(&rec.session_id).is_ok() {
                        if rec.ended {
                            let _ = remove_file_with_retry(&path);
                            out.push(rec);
                        } else if now_ms.saturating_sub(rec.updated_at_ms) <= 120_000 {
                            out.push(rec);
                        } else {
                            let _ = remove_file_with_retry(&path);
                        }
                    }
                }
            }
        }
        out
    }

    /// Drains bounded, non-symlink watch event files written by Claude Code 2.1+ sandboxed `register.ts`.
    pub fn drain_claude_event_files(&self) -> Vec<ClaudeFileWatchEvent> {
        let dir = self.root.join("claude").join("_events");
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 16 * 1024 {
                continue;
            }
            if let Ok(raw) = std::fs::read_to_string(&path) {
                if let Ok(ev) = serde_json::from_str::<ClaudeFileWatchEvent>(&raw) {
                    if validate_session_id(&ev.session_id).is_ok() {
                        out.push(ev);
                    }
                }
            }
            let _ = remove_file_with_retry(&path);
        }
        out
    }

    /// Reads `<msg_id>.dispatching` if present and valid (for sandboxed Claude file-channel reconciliation).
    pub fn read_external_dispatching(
        &self,
        client: ClientKind,
        session_id: &str,
        msg_id: &str,
    ) -> Option<DispatchingFile> {
        parse_canonical_uuid(msg_id).ok()?;
        let dir = self.session_dir(client, session_id).ok()?;
        let path = dir.join(format!("{msg_id}.dispatching"));
        let meta = std::fs::symlink_metadata(&path).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 16 * 1024 {
            return None;
        }
        let raw = std::fs::read_to_string(&path).ok()?;
        let disp: DispatchingFile = serde_json::from_str(&raw).ok()?;
        if disp.msg_id == msg_id && validate_host_id(&disp.from_host).is_ok() {
            Some(disp)
        } else {
            None
        }
    }

    /// Reads `<msg_id>.result.json` if present and valid (for sandboxed Claude file-channel reconciliation).
    pub fn read_external_result(
        &self,
        client: ClientKind,
        session_id: &str,
        msg_id: &str,
    ) -> Option<ResultFile> {
        parse_canonical_uuid(msg_id).ok()?;
        let dir = self.session_dir(client, session_id).ok()?;
        let path = dir.join(format!("{msg_id}.result.json"));
        let meta = std::fs::symlink_metadata(&path).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 64 * 1024 {
            return None;
        }
        let raw = std::fs::read_to_string(&path).ok()?;
        let rf: ResultFile = serde_json::from_str(&raw).ok()?;
        if rf.msg_id == msg_id && validate_host_id(&rf.from_host).is_ok() {
            Some(rf)
        } else {
            None
        }
    }

    /// Dekker mutual-exclusion withdrawal for sandboxed file-channel messages (PR #4 P1):
    /// 1. Atomically hardlink `<msg_id>.claim` (`untaken: true`) FIRST (via `try_claim_untaken`).
    /// 2. THEN re-check whether `<msg_id>.dispatching` exists on disk.
    ///
    /// Returns `Ok(true)` ONLY if `.claim` won AND `.dispatching` is still absent afterward;
    /// if `.dispatching` already exists (plugin entered its write-first window), returns `Ok(false)`
    /// so the caller MUST report `Uncertain` (NEVER `NeedsPickup` / double delivery!).
    pub fn try_withdraw_file_channel_dekker(
        &self,
        client: ClientKind,
        session_id: &str,
        from_host: &str,
        msg_id: &str,
        now_ms: i64,
    ) -> Result<bool, InboxError> {
        let claimed_untaken =
            self.try_claim_untaken(client, session_id, from_host, msg_id, now_ms)?;
        if !claimed_untaken {
            return Ok(false);
        }
        // Re-check `.dispatching` AFTER `.claim` is durably linked on disk!
        let dir = self.session_dir(client, session_id)?;
        Ok(!dir.join(format!("{msg_id}.dispatching")).exists())
    }

    /// Cleans up payload/dispatching/claim/result files after sandboxed Claude file-channel sync.
    pub fn cleanup_file_channel_message(
        &self,
        client: ClientKind,
        session_id: &str,
        msg_id: &str,
    ) -> Result<(), InboxError> {
        parse_canonical_uuid(msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.json")));
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.dispatching")));
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.claim")));
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.result.json")));
        Ok(())
    }

    /// Plugin-side Step 3 (combined helper): writes durable `<msg_id>.result.json` FIRST (`fsync`),
    /// removes payload `<msg_id>.json`, and verifies `.active` `claim_id` ownership before unlinking.
    pub fn write_external_result_and_release(
        &self,
        client: ClientKind,
        session_id: &str,
        res: &ResultFile,
    ) -> Result<bool, InboxError> {
        self.write_external_result_only(client, session_id, res)?;
        self.cleanup_external_after_result(client, session_id, &res.msg_id, &res.claim_id)
    }

    /// Releases a pre-dispatch claim cleanly when permit acquisition was denied (never invoked host).
    pub fn abort_external_pre_dispatch(
        &self,
        client: ClientKind,
        session_id: &str,
        msg_id: &str,
        claim_id: &str,
        drop_payload: bool,
    ) -> Result<(), InboxError> {
        parse_canonical_uuid(msg_id)
            .map_err(|e| InboxError::InvalidIdentifier(e.to_string()))?;
        let dir = self.session_dir(client, session_id)?;
        if drop_payload {
            let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.json")));
        }
        let _ = remove_file_with_retry(&dir.join(format!("{msg_id}.claim")));
        let active_name = Self::active_file_name(session_id);
        let _ = self.release_active_if_owner(&dir, &active_name, claim_id);
        Ok(())
    }

    /// Explicit human-triggered manual escape hatch (`agent-mesh inbox reset <client> <session_id>`).
    pub fn reset_session_inbox(
        &self,
        client: ClientKind,
        session_id: &str,
        store: &MeshStore,
        now_ms: i64,
    ) -> Result<RecoveryOutcome, InboxError> {
        let mut out = self.recover_session_inbox(client, session_id, store, true, now_ms)?;
        let dir = self.session_dir(client, session_id)?;
        let active_path = dir.join(Self::active_file_name(session_id));

        if active_path.exists() {
            if let Ok(raw) = std::fs::read_to_string(&active_path) {
                if let Ok(active) = serde_json::from_str::<ActiveLockFile>(&raw) {
                    let res_path = dir.join(format!("{}.result.json", active.msg_id));
                    let has_confirmed = std::fs::read_to_string(&res_path)
                        .ok()
                        .and_then(|s| serde_json::from_str::<ResultFile>(&s).ok())
                        .map(|r| r.state.is_confirmed_terminal())
                        .unwrap_or(false);
                    if !has_confirmed {
                        let rf = ResultFile {
                            from_host: active.from_host.clone(),
                            msg_id: active.msg_id.clone(),
                            permit_id: None,
                            claim_id: active.claim_id.clone(),
                            state: MessageState::Uncertain,
                            reason: Some("manual_inbox_reset".into()),
                            turn_id: None,
                            finished_at_ms: now_ms,
                        };
                        store.reconcile_inbound_monotonic(
                            &active.from_host,
                            &active.msg_id,
                            MessageState::Uncertain,
                            rf.reason.clone(),
                            None,
                            now_ms,
                        )?;
                        write_private_atomic(&res_path, &serde_json::to_vec(&rf)?)?;
                        out.marked_uncertain.push(active.msg_id.clone());
                    }
                    let _ = remove_file_with_retry(&dir.join(format!("{}.json", active.msg_id)));
                }
            }
            remove_file_with_retry(&active_path)?;
            out.unblocked_dead_active = true;
            out.health = InboxHealth::Healthy;
        }
        Ok(out)
    }

    /// Daemon expiry sweep: atomically claims expired `<msg_id>.claim` (`untaken=true`)
    /// before removing payload and marking `Expired` in SQLite.
    pub fn sweep_expired_messages(
        &self,
        client: ClientKind,
        session_id: &str,
        store: &MeshStore,
        now_ms: i64,
    ) -> Result<usize, InboxError> {
        let pending = self.list_pending_messages(client, session_id)?;
        let dir = self.session_dir(client, session_id)?;
        let mut expired_count = 0;
        for msg in pending {
            if now_ms < msg.expires_at_ms {
                continue;
            }
            let claim_name = format!("{}.claim", msg.msg_id);
            let claim = ClaimFile {
                claim_id: Uuid::new_v4().hyphenated().to_string(),
                from_host: msg.from_host.clone(),
                msg_id: msg.msg_id.clone(),
                holder: current_process_identity(),
                untaken: true,
                created_at_ms: now_ms,
            };
            if publish_exclusive_hardlink(&dir, &claim_name, &serde_json::to_vec(&claim)?)? {
                let _ = remove_file_with_retry(&dir.join(format!("{}.json", msg.msg_id)));
                let _ = store.reconcile_inbound_monotonic(
                    &msg.from_host,
                    &msg.msg_id,
                    MessageState::Expired,
                    Some("expired_untaken".into()),
                    None,
                    now_ms,
                )?;
                expired_count += 1;
            }
        }
        // Also prune terminal `.result.json` files older than the 7-day receipt retention window.
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            if !name.ends_with(".result.json") {
                continue;
            }
            if let Ok(raw) = std::fs::read_to_string(entry.path()) {
                if let Ok(rf) = serde_json::from_str::<ResultFile>(&raw) {
                    if now_ms.saturating_sub(rf.finished_at_ms) >= mesh_store::RECEIPT_RETENTION_MS {
                        let _ = remove_file_with_retry(&entry.path());
                    }
                }
            }
        }
        Ok(expired_count)
    }
}

fn file_age_ms(path: &Path, now_ms: i64) -> Option<i64> {
    let meta = std::fs::metadata(path).ok()?;
    let mtime = meta.modified().ok()?;
    let mtime_ms = mtime.duration_since(UNIX_EPOCH).ok()?.as_millis() as i64;
    Some(now_ms.saturating_sub(mtime_ms))
}

/// Bounded retry on transient file-sharing conflicts (e.g. antivirus/indexer handles on Windows).
fn remove_file_with_retry(path: &Path) -> Result<(), std::io::Error> {
    let mut last_err = None;
    for attempt in 0..5 {
        match std::fs::remove_file(path) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                std::thread::sleep(Duration::from_millis(10 * (attempt + 1)));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| std::io::Error::other("remove_file failed")))
}

pub fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
