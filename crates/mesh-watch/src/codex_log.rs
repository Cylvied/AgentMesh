use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use mesh_protocol::{ApprovalKind, CapabilityStatus, ClientKind, ReasonCode};

use crate::{ApprovalSource, WatchEngine, WatchEvent, WatchEventKind};

const MAX_TAIL_BYTES_PER_POLL: usize = 256 * 1024;
const MAX_TRACKED_LOG_FILES: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexLogAction {
    ApprovalRequired {
        session_id: String,
        turn_id: String,
        request_id: String,
        approval_kind: ApprovalKind,
        event_ts_ms: i64,
    },
    ClearApproval {
        session_id: String,
        request_id: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexLogLineOutcome {
    Action(CodexLogAction),
    IgnoredBenign,
    SchemaDrift,
}

fn is_key_boundary(bytes: &[u8], idx: usize) -> bool {
    if idx == 0 {
        return true;
    }
    let prev = bytes[idx - 1];
    !(prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'-')
}

fn extract_kv_token(line: &str, keys: &[&str]) -> Option<String> {
    let bytes = line.as_bytes();
    for key in keys {
        // Match `key=value` or `key="value"` strictly on a non-identifier boundary.
        let eq_pat = format!("{key}=");
        let mut search_from = 0usize;
        while let Some(rel) = line[search_from..].find(&eq_pat) {
            let idx = search_from + rel;
            if is_key_boundary(bytes, idx) {
                let rest = &line[idx + eq_pat.len()..];
                let val = parse_token_value(rest);
                if !val.is_empty() {
                    return Some(val);
                }
            }
            search_from = idx + eq_pat.len();
        }
        // Match JSON `"key":"value"`.
        let json_pat = format!("\"{key}\":");
        if let Some(idx) = line.find(&json_pat) {
            let rest = line[idx + json_pat.len()..].trim_start();
            let val = parse_token_value(rest);
            if !val.is_empty() {
                return Some(val);
            }
        }
    }
    None
}

fn parse_token_value(rest: &str) -> String {
    if let Some(after_quote) = rest.strip_prefix('"') {
        let end = after_quote.find('"').unwrap_or(after_quote.len());
        return after_quote[..end].trim().to_owned();
    }
    if let Some(after_quote) = rest.strip_prefix('\'') {
        let end = after_quote.find('\'').unwrap_or(after_quote.len());
        return after_quote[..end].trim().to_owned();
    }
    let end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, ',' | '}' | ']' | ')' | ';'))
        .unwrap_or(rest.len());
    rest[..end].trim().to_owned()
}

fn infer_approval_kind(line_lower: &str) -> ApprovalKind {
    if line_lower.contains("commandexecution")
        || line_lower.contains("command")
        || line_lower.contains("exec")
        || line_lower.contains("shell")
    {
        ApprovalKind::CommandExecution
    } else if line_lower.contains("filechange")
        || line_lower.contains("patch")
        || line_lower.contains("file_change")
        || line_lower.contains("apply_patch")
        || line_lower.contains("edit")
    {
        ApprovalKind::FileChange
    } else {
        ApprovalKind::Permission
    }
}

fn is_placeholder_request_id(id: &str) -> bool {
    matches!(
        id.to_ascii_lowercase().as_str(),
        "null" | "undefined" | "none" | "true" | "false" | "nan" | "redacted"
    )
}

/// Pure parser for Codex Desktop `[desktop-notifications]` log lines (§7.1 & Phase 0 C08).
/// Matches real Codex Desktop format (`conversationId=...`, `requestId=...`,
/// `received approval` / `suppressed approval` / `show notification kind=permission`).
/// Never logs or exposes raw log text; unknown permission structures report `SchemaDrift`.
pub fn parse_codex_desktop_log_line(line: &str, default_ts_ms: i64) -> CodexLogLineOutcome {
    if !line.contains("[desktop-notifications]") {
        return CodexLogLineOutcome::IgnoredBenign;
    }
    let lower = line.to_ascii_lowercase();

    // Explicit clear / settle events.
    let is_clear = lower.contains("approval resolved")
        || lower.contains("approval completed")
        || lower.contains("approval dismissed")
        || lower.contains("approval denied")
        || lower.contains("approval cancelled")
        || lower.contains("approval canceled")
        || lower.contains("clear notification")
        || lower.contains("dismiss notification");
    if is_clear {
        let Some(session_id) = extract_kv_token(
            line,
            &[
                "conversationId",
                "conversation_id",
                "thread_id",
                "threadId",
                "session_id",
                "sessionId",
            ],
        ) else {
            return CodexLogLineOutcome::SchemaDrift;
        };
        let request_id = extract_kv_token(line, &["requestId", "request_id", "approval_id", "id"])
            .filter(|r| !is_placeholder_request_id(r));
        return CodexLogLineOutcome::Action(CodexLogAction::ClearApproval {
            session_id,
            request_id,
        });
    }

    // Benign known non-approval notifications observed on real Mac & Windows Codex Desktop logs.
    if lower.contains("kind=agent-message")
        || lower.contains("kind=\"agent-message\"")
        || lower.contains("kind=turn-complete")
        || lower.contains("kind=\"turn-complete\"")
        || lower.contains("service starting")
        || lower.contains("forward show")
        || lower.contains("emit action")
        || lower.contains("notification click")
    {
        return CodexLogLineOutcome::IgnoredBenign;
    }

    // Trigger lines (§7.1 + real Codex Desktop):
    // `received approval`, `suppressed approval` (window focused), or `show notification kind=permission`.
    let is_approval_trigger = lower.contains("received approval")
        || lower.contains("suppressed approval")
        || (lower.contains("show notification")
            && (lower.contains("kind=permission")
                || lower.contains("kind=\"permission\"")
                || lower.contains("kind=approval")
                || lower.contains("kind=\"approval\"")));
    if is_approval_trigger {
        let Some(session_id) = extract_kv_token(
            line,
            &[
                "conversationId",
                "conversation_id",
                "thread_id",
                "threadId",
                "session_id",
                "sessionId",
            ],
        ) else {
            return CodexLogLineOutcome::SchemaDrift;
        };
        let Some(request_id) =
            extract_kv_token(line, &["requestId", "request_id", "approval_id", "id"])
                .filter(|r| !is_placeholder_request_id(r))
        else {
            return CodexLogLineOutcome::SchemaDrift;
        };
        let turn_id = extract_kv_token(line, &["turn_id", "turnId"])
            .unwrap_or_else(|| format!("log-{request_id}"));
        let event_ts_ms = extract_kv_token(line, &["ts_ms", "timestamp_ms"])
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(default_ts_ms);
        return CodexLogLineOutcome::Action(CodexLogAction::ApprovalRequired {
            session_id,
            turn_id,
            request_id,
            approval_kind: infer_approval_kind(&lower),
            event_ts_ms,
        });
    }

    // Other `[desktop-notifications]` lines referencing permission/approval with unknown format -> drift.
    if lower.contains("permission") || lower.contains("approval") {
        return CodexLogLineOutcome::SchemaDrift;
    }

    CodexLogLineOutcome::IgnoredBenign
}

/// Discovers recent `codex-desktop-*.log` files recursively (up to depth 4 for `YYYY/MM/DD`),
/// sorted newest-first and capped at `MAX_TRACKED_LOG_FILES`.
pub fn find_recent_codex_desktop_logs(dirs: &[PathBuf]) -> Vec<PathBuf> {
    let mut found: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for root in dirs {
        if !root.is_dir() {
            continue;
        }
        scan_log_dir_all(root, 0, &mut found);
    }
    found.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    found
        .into_iter()
        .take(MAX_TRACKED_LOG_FILES)
        .map(|(_, p)| p)
        .collect()
}

/// Discovers the single newest `codex-desktop-*.log` file recursively (up to depth 4).
pub fn find_latest_codex_desktop_log(dirs: &[PathBuf]) -> Option<PathBuf> {
    find_recent_codex_desktop_logs(dirs).into_iter().next()
}

fn scan_log_dir_all(
    dir: &Path,
    depth: usize,
    out: &mut Vec<(std::time::SystemTime, PathBuf)>,
) {
    if depth > 4 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            scan_log_dir_all(&path, depth + 1, out);
        } else if meta.is_file() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with("codex-desktop-") && name.ends_with(".log") {
                let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                out.push((mtime, path));
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CodexLogPollReport {
    pub approvals_ingested: usize,
    pub clears_applied: usize,
    pub schema_drift_lines: usize,
}

#[derive(Default)]
struct FileCursor {
    offset: u64,
    partial_line: String,
}

/// Incremental multi-file fallback log tailer for Codex Desktop `[desktop-notifications]` (§7.1 & §7.2).
/// Tracks concurrent renderer logs and always seeks to EOF on startup and on authoritative-source cutover.
pub struct CodexDesktopLogTailer {
    log_dirs: Vec<PathBuf>,
    cursors: HashMap<PathBuf, FileCursor>,
    drift_detected: bool,
}

impl CodexDesktopLogTailer {
    pub fn new(log_dirs: Vec<PathBuf>) -> Self {
        Self {
            log_dirs,
            cursors: HashMap::new(),
            drift_detected: false,
        }
    }

    pub fn has_log_source(&self) -> bool {
        !self.cursors.is_empty() || find_latest_codex_desktop_log(&self.log_dirs).is_some()
    }

    pub fn fallback_capability(&self) -> CapabilityStatus {
        if self.drift_detected {
            CapabilityStatus::Unavailable(ReasonCode::SchemaDrift)
        } else if self.has_log_source() {
            CapabilityStatus::Supported
        } else {
            CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        }
    }

    /// Advances cursors strictly to the current end of all recent log files (used on startup
    /// baseline AND on runtime source cutover per §7.2).
    pub fn seek_to_end(&mut self) {
        self.cursors.clear();
        for path in find_recent_codex_desktop_logs(&self.log_dirs) {
            let len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            self.cursors.insert(
                path,
                FileCursor {
                    offset: len,
                    partial_line: String::new(),
                },
            );
        }
    }

    /// Performs bounded filesystem polling ONLY (zero WatchEngine lock held during disk I/O!).
    pub fn poll_actions(&mut self, now_ms: i64) -> (Vec<CodexLogAction>, usize) {
        let mut actions = Vec::new();
        let mut drift_lines = 0usize;
        let active_logs = find_recent_codex_desktop_logs(&self.log_dirs);
        if active_logs.is_empty() {
            return (actions, drift_lines);
        }

        // Retain only currently active recent log cursors to bound memory.
        let active_set: std::collections::HashSet<&PathBuf> = active_logs.iter().collect();
        self.cursors.retain(|p, _| active_set.contains(p));

        for path in active_logs {
            let Ok(mut file) = File::open(&path) else {
                continue;
            };
            let Ok(meta) = file.metadata() else {
                continue;
            };
            let cursor = self.cursors.entry(path.clone()).or_default();
            if meta.len() < cursor.offset {
                cursor.offset = 0;
                cursor.partial_line.clear();
            }
            if meta.len() == cursor.offset {
                continue;
            }
            if file.seek(SeekFrom::Start(cursor.offset)).is_err() {
                continue;
            }
            let mut buf = Vec::new();
            let Ok(read_n) = file
                .take(MAX_TAIL_BYTES_PER_POLL as u64)
                .read_to_end(&mut buf)
            else {
                continue;
            };
            cursor.offset = cursor.offset.saturating_add(read_n as u64);

            let chunk = String::from_utf8_lossy(&buf);
            cursor.partial_line.push_str(&chunk);
            // P2-8: Guard against unbounded growth if a log file lacks newlines.
            if cursor.partial_line.len() > 64 * 1024 && !cursor.partial_line.contains('\n') {
                cursor.partial_line.clear();
            }

            let mut complete_lines = Vec::new();
            while let Some(nl) = cursor.partial_line.find('\n') {
                let line = cursor.partial_line[..nl]
                    .trim_end_matches('\r')
                    .to_owned();
                cursor.partial_line.drain(..=nl);
                complete_lines.push(line);
            }

            for line in complete_lines {
                match parse_codex_desktop_log_line(&line, now_ms) {
                    CodexLogLineOutcome::Action(act) => actions.push(act),
                    CodexLogLineOutcome::IgnoredBenign => {}
                    CodexLogLineOutcome::SchemaDrift => {
                        self.drift_detected = true;
                        drift_lines += 1;
                    }
                }
            }
        }

        (actions, drift_lines)
    }

    /// Pure in-memory application of already-parsed log actions into `WatchEngine`.
    pub fn apply_actions_to_watch(
        actions: Vec<CodexLogAction>,
        drift_lines: usize,
        host: &str,
        host_label: &str,
        watch: &mut WatchEngine,
    ) -> CodexLogPollReport {
        let mut report = CodexLogPollReport {
            approvals_ingested: 0,
            clears_applied: 0,
            schema_drift_lines: drift_lines,
        };
        for action in actions {
            match action {
                CodexLogAction::ApprovalRequired {
                    session_id,
                    turn_id,
                    request_id,
                    approval_kind,
                    event_ts_ms,
                } => {
                    let ev = WatchEvent {
                        host: host.to_owned(),
                        host_label: host_label.to_owned(),
                        client: ClientKind::Codex,
                        session_id,
                        turn_id,
                        interaction_id: format!("codex_log:{request_id}"),
                        kind: WatchEventKind::ApprovalRequired(approval_kind),
                        source: ApprovalSource::FallbackLogOrNotif,
                        project_key: None,
                        interactive_surface: None,
                        event_ts_ms,
                    };
                    watch.ingest(ev);
                    report.approvals_ingested += 1;
                }
                CodexLogAction::ClearApproval {
                    session_id,
                    request_id,
                } => {
                    let iid = request_id.map(|r| format!("codex_log:{r}"));
                    watch.clear_session_waits(host, ClientKind::Codex, &session_id, iid.as_deref());
                    report.clears_applied += 1;
                }
            }
        }
        report
    }

    /// Convenience helper combining `poll_actions` and `apply_actions_to_watch` for synchronous tests.
    pub fn poll_into_watch(
        &mut self,
        host: &str,
        host_label: &str,
        watch: &mut WatchEngine,
        now_ms: i64,
    ) -> CodexLogPollReport {
        let (actions, drift_lines) = self.poll_actions(now_ms);
        Self::apply_actions_to_watch(actions, drift_lines, host, host_label, watch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_protocol::WatchConfig;
    use std::collections::BTreeMap;
    use std::io::Write;

    #[test]
    fn parses_approval_trigger_clear_benign_and_drift() {
        let trig = parse_codex_desktop_log_line(
            "2026-12-25T10:00:00Z INFO [desktop-notifications] show notification kind=permission thread_id=thr-1 request_id=req-42 turn_id=t-9 command",
            5_000,
        );
        assert_eq!(
            trig,
            CodexLogLineOutcome::Action(CodexLogAction::ApprovalRequired {
                session_id: "thr-1".into(),
                turn_id: "t-9".into(),
                request_id: "req-42".into(),
                approval_kind: ApprovalKind::CommandExecution,
                event_ts_ms: 5_000,
            })
        );

        let clear = parse_codex_desktop_log_line(
            "2026-12-25T10:00:05Z INFO [desktop-notifications] approval resolved thread_id=thr-1 request_id=req-42",
            6_000,
        );
        assert_eq!(
            clear,
            CodexLogLineOutcome::Action(CodexLogAction::ClearApproval {
                session_id: "thr-1".into(),
                request_id: Some("req-42".into()),
            })
        );

        // Real Mac/Windows Codex Desktop approval line (`conversationId=`, `kind=fileChange`, `requestId=`)
        let real_desktop = parse_codex_desktop_log_line(
            "2026-12-25T10:00:00.123Z info [electron-message-handler] [desktop-notifications] received approval conversationId=01a2aaf5-149e-7c91-908d-4a96de3897cd kind=fileChange rendererWebContentsId=2 rendererWindowAppearance=primary rendererWindowFocused=false rendererWindowId=1 rendererWindowVisible=true requestId=27",
            5_000,
        );
        assert_eq!(
            real_desktop,
            CodexLogLineOutcome::Action(CodexLogAction::ApprovalRequired {
                session_id: "01a2aaf5-149e-7c91-908d-4a96de3897cd".into(),
                turn_id: "log-27".into(),
                request_id: "27".into(),
                approval_kind: ApprovalKind::FileChange,
                event_ts_ms: 5_000,
            })
        );

        // Real suppressed approval (window focused) MUST NOT trigger SchemaDrift!
        let suppressed = parse_codex_desktop_log_line(
            "2026-12-25T10:00:00.500Z debug [electron-message-handler] [desktop-notifications] suppressed approval conversationId=01a2aaf5-149e-7c91-908d-4a96de3897cd rendererWebContentsId=2 rendererWindowAppearance=primary rendererWindowFocused=true rendererWindowId=1 rendererWindowVisible=true requestId=28",
            5_500,
        );
        assert!(matches!(
            suppressed,
            CodexLogLineOutcome::Action(CodexLogAction::ApprovalRequired { .. })
        ));

        // Phase 0 C08 benign agent-message and turn-complete lines must be ignored cleanly (not drift).
        let benign = parse_codex_desktop_log_line(
            "2026-12-25T10:00:01Z INFO [desktop-notifications] show notification kind=agent-message thread_id=thr-1",
            5_000,
        );
        assert_eq!(benign, CodexLogLineOutcome::IgnoredBenign);
        let benign_tc = parse_codex_desktop_log_line(
            "2026-12-25T10:00:01Z info [electron-message-handler] [desktop-notifications] show notification kind=turn-complete",
            5_000,
        );
        assert_eq!(benign_tc, CodexLogLineOutcome::IgnoredBenign);

        // Missing request_id on permission line -> SchemaDrift!
        let drift = parse_codex_desktop_log_line(
            "2026-12-25T10:00:02Z INFO [desktop-notifications] show notification kind=permission thread_id=thr-1",
            5_000,
        );
        assert_eq!(drift, CodexLogLineOutcome::SchemaDrift);
    }

    #[test]
    fn tailer_seeks_to_end_on_cutover_and_ingests_only_new_approvals() {
        let td = tempfile::tempdir().unwrap();
        let dated = td.path().join("2026").join("12").join("25");
        std::fs::create_dir_all(&dated).unwrap();
        let log_file = dated.join("codex-desktop-1.log");

        {
            let mut f = File::create(&log_file).unwrap();
            writeln!(
                f,
                "INFO [desktop-notifications] received approval thread_id=thr-old request_id=req-old"
            )
            .unwrap();
        }

        let mut watch = WatchEngine::new(WatchConfig::default(), BTreeMap::new());
        watch.set_initial_approval_source(
            "win",
            ClientKind::Codex,
            ApprovalSource::FallbackLogOrNotif,
        );
        let mut tailer = CodexDesktopLogTailer::new(vec![td.path().to_path_buf()]);
        tailer.seek_to_end();

        // Pre-existing line MUST NOT replay!
        let r0 = tailer.poll_into_watch("win", "Win", &mut watch, 2_000);
        assert_eq!(r0.approvals_ingested, 0);
        assert_eq!(watch.queued_len(), 0);

        // Append a new approval line -> ingested!
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&log_file)
                .unwrap();
            writeln!(
                f,
                "INFO [desktop-notifications] received approval thread_id=thr-2 request_id=req-77 turn_id=t-2 file_change"
            )
            .unwrap();
        }
        let r1 = tailer.poll_into_watch("win", "Win", &mut watch, 3_000);
        assert_eq!(r1.approvals_ingested, 1);
        assert_eq!(watch.queued_len(), 1);
        assert_eq!(watch.active_wait_count(), 1);

        // Append approval resolved -> cleared!
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&log_file)
                .unwrap();
            writeln!(
                f,
                "INFO [desktop-notifications] approval resolved thread_id=thr-2 request_id=req-77"
            )
            .unwrap();
        }
        let r2 = tailer.poll_into_watch("win", "Win", &mut watch, 4_000);
        assert_eq!(r2.clears_applied, 1);
        assert_eq!(watch.active_wait_count(), 0);
    }
}
