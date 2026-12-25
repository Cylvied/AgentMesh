use std::collections::HashSet;
use std::path::Path;

use rusqlite::{types::ValueRef, Connection, OpenFlags};

use crate::StoreError;

/// Opens an external client SQLite database in strict short-lived read-only mode (§3.1).
/// Never creates files, never writes WAL headers, and enforces `PRAGMA query_only = ON`.
pub fn open_external_readonly(path: &Path) -> Result<Connection, StoreError> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.execute_batch(
        "
        PRAGMA query_only = ON;
        PRAGMA busy_timeout = 1000;
        ",
    )?;
    Ok(conn)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravitySummaryRow {
    pub conversation_id: String,
    pub raw_summary: Vec<u8>,
    pub has_waiting_steps: Option<bool>,
    pub non_top_level: Option<bool>,
    pub spawner_conversation_id: Option<String>,
    pub project_key: Option<String>,
    pub updated_at_ms: Option<i64>,
    pub status: Option<String>,
    pub title: Option<String>,
    pub step_count: Option<u32>,
    pub workspace_uris: Vec<String>,
}

impl AntigravitySummaryRow {
    /// Returns true when SQL metadata indicates the conversation is currently running/busy
    /// (or when the legacy DB omits the `status` column).
    pub fn is_active_for_watch(&self) -> bool {
        match self.status.as_deref() {
            None => true,
            Some("CASCADE_RUN_STATUS_RUNNING" | "CASCADE_RUN_STATUS_BUSY") => true,
            Some(_) => false,
        }
    }
}

/// Parses either integer epoch (seconds or milliseconds) or ISO-8601 / SQLite UTC datetime text
/// (e.g. `2026-12-25 08:46:06.552616+00:00` or `2026-12-25T08:46:06Z`) without panicking or failing.
fn parse_sqlite_timestamp_ms(val: ValueRef<'_>) -> Option<i64> {
    match val {
        ValueRef::Null => None,
        ValueRef::Integer(v) => Some(if v > 0 && v < 10_000_000_000 {
            v.saturating_mul(1000)
        } else {
            v
        }),
        ValueRef::Real(f) if f.is_finite() => {
            let v = f as i64;
            Some(if v > 0 && v < 10_000_000_000 {
                v.saturating_mul(1000)
            } else {
                v
            })
        }
        ValueRef::Text(bytes) => {
            let s = std::str::from_utf8(bytes).ok()?.trim();
            if let Ok(v) = s.parse::<i64>() {
                return Some(if v > 0 && v < 10_000_000_000 {
                    v.saturating_mul(1000)
                } else {
                    v
                });
            }
            parse_iso_datetime_to_epoch_ms(s)
        }
        _ => None,
    }
}

fn parse_iso_datetime_to_epoch_ms(s: &str) -> Option<i64> {
    // Expect at least `YYYY-MM-DD HH:MM:SS` or `YYYY-MM-DDTHH:MM:SS`
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || (b[10] != b' ' && b[10] != b'T') {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: i64 = s.get(5..7)?.parse().ok()?;
    let day: i64 = s.get(8..10)?.parse().ok()?;
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let min: i64 = s.get(14..16)?.parse().ok()?;
    let sec: i64 = s.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 59 {
        return None;
    }

    let rest = s.get(19..).unwrap_or("");
    let mut frac_ms: i64 = 0;
    let tz_part = if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot
            .bytes()
            .take_while(|c| c.is_ascii_digit())
            .count();
        let digits = &after_dot[..digits_len];
        if !digits.is_empty() {
            let mut padded = digits.chars().take(3).collect::<String>();
            while padded.len() < 3 {
                padded.push('0');
            }
            frac_ms = padded.parse().unwrap_or(0);
        }
        &after_dot[digits_len..]
    } else {
        rest
    };

    let tz_offset_secs: i64 = if tz_part.is_empty() || tz_part == "Z" || tz_part == "z" {
        0
    } else if tz_part.len() >= 6 && (tz_part.starts_with('+') || tz_part.starts_with('-')) {
        let sign: i64 = if tz_part.starts_with('-') { -1 } else { 1 };
        let th: i64 = tz_part.get(1..3)?.parse().ok()?;
        let tm: i64 = tz_part.get(4..6)?.parse().ok()?;
        sign * (th * 3600 + tm * 60)
    } else {
        0
    };

    // Howard Hinnant civil-from-days inverse (UTC days since 1970-01-01).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + hour * 3600 + min * 60 + sec - tz_offset_secs;
    Some(secs.saturating_mul(1000).saturating_add(frac_ms))
}

fn parse_workspace_uris_field(raw: Option<String>) -> Vec<String> {
    let Some(s) = raw else {
        return Vec::new();
    };
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if let Ok(arr) = serde_json::from_str::<Vec<String>>(trimmed) {
        return arr;
    }
    vec![trimmed.to_owned()]
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityDbSnapshot {
    pub schema_drift: bool,
    pub has_waiting_steps_col: bool,
    pub rows: Vec<AntigravitySummaryRow>,
}

fn table_columns(conn: &Connection, table: &str) -> Result<HashSet<String>, StoreError> {
    // Only called with static allowlisted table names.
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<HashSet<String>, _>>()?;
    Ok(cols)
}

/// Reads top-level Antigravity conversation summaries from either App (`antigravity/conversation_summaries.db`,
/// without `has_waiting_steps`) or CLI (`antigravity-cli/conversation_summaries.db`, with `has_waiting_steps`,
/// `non_top_level`, `spawner_conversation_id`) over a short-lived read-only connection.
pub fn read_antigravity_summaries_ro(path: &Path) -> Result<AntigravityDbSnapshot, StoreError> {
    let conn = open_external_readonly(path)?;
    let cols = table_columns(&conn, "conversation_summaries")?;
    if cols.is_empty() {
        return Ok(AntigravityDbSnapshot {
            schema_drift: true,
            has_waiting_steps_col: false,
            rows: Vec::new(),
        });
    }

    let id_col = if cols.contains("conversation_id") {
        "conversation_id"
    } else if cols.contains("id") {
        "id"
    } else {
        return Ok(AntigravityDbSnapshot {
            schema_drift: true,
            has_waiting_steps_col: false,
            rows: Vec::new(),
        });
    };

    let blob_col = if cols.contains("raw_summary") {
        "raw_summary"
    } else {
        return Ok(AntigravityDbSnapshot {
            schema_drift: true,
            has_waiting_steps_col: false,
            rows: Vec::new(),
        });
    };

    let has_waiting_col = cols.contains("has_waiting_steps");
    let wait_expr = if has_waiting_col {
        "has_waiting_steps"
    } else {
        "NULL"
    };
    let non_top_expr = if cols.contains("non_top_level") {
        "non_top_level"
    } else {
        "NULL"
    };
    let spawner_expr = if cols.contains("spawner_conversation_id") {
        "spawner_conversation_id"
    } else {
        "NULL"
    };
    let project_expr = if cols.contains("project_id") {
        "project_id"
    } else if cols.contains("workspace_uri") {
        "workspace_uri"
    } else if cols.contains("cwd") {
        "cwd"
    } else {
        "NULL"
    };
    let updated_expr = if cols.contains("updated_at_ms") {
        "updated_at_ms"
    } else if cols.contains("updated_at") {
        "updated_at"
    } else if cols.contains("last_modified_time") {
        "last_modified_time"
    } else {
        "NULL"
    };
    let status_expr = if cols.contains("status") {
        "status"
    } else {
        "NULL"
    };
    let title_expr = if cols.contains("title") {
        "title"
    } else {
        "NULL"
    };
    let step_count_expr = if cols.contains("step_count") {
        "step_count"
    } else {
        "NULL"
    };
    let parent_expr = if cols.contains("parent_conversation_id") {
        "parent_conversation_id"
    } else {
        "NULL"
    };
    let nesting_expr = if cols.contains("nesting_depth") {
        "nesting_depth"
    } else {
        "NULL"
    };
    let killed_expr = if cols.contains("killed") {
        "killed"
    } else {
        "NULL"
    };
    let ws_expr = if cols.contains("workspace_uris") {
        "workspace_uris"
    } else if cols.contains("workspace_uri") {
        "workspace_uri"
    } else {
        "NULL"
    };

    let order_clause = if updated_expr != "NULL" {
        format!(" ORDER BY {updated_expr} DESC")
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT {id_col}, {blob_col}, {wait_expr}, {non_top_expr}, {spawner_expr}, {project_expr}, \
         {updated_expr}, {status_expr}, {title_expr}, {step_count_expr}, {parent_expr}, {nesting_expr}, \
         {killed_expr}, {ws_expr} \
         FROM conversation_summaries{order_clause}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = Vec::new();
    let iter = stmt.query_map([], |row| {
        let conversation_id: String = row.get(0)?;
        let raw_summary: Vec<u8> = row.get::<_, Option<Vec<u8>>>(1)?.unwrap_or_default();
        let has_waiting_steps: Option<bool> = row.get::<_, Option<i64>>(2)?.map(|v| v != 0);
        let non_top_level: Option<bool> = row.get::<_, Option<i64>>(3)?.map(|v| v != 0);
        let spawner_conversation_id: Option<String> = row.get(4)?;
        let project_key: Option<String> = row.get(5)?;
        let updated_at_ms = parse_sqlite_timestamp_ms(row.get_ref(6)?);
        let status: Option<String> = row.get(7)?;
        let title: Option<String> = row.get(8)?;
        let step_count: Option<u32> = row
            .get::<_, Option<i64>>(9)?
            .and_then(|v| u32::try_from(v).ok());
        let parent_conversation_id: Option<String> = row.get(10)?;
        let nesting_depth: Option<i64> = row.get(11)?;
        let killed: Option<i64> = row.get(12)?;
        let workspace_uris = parse_workspace_uris_field(row.get::<_, Option<String>>(13)?);
        Ok((
            parent_conversation_id,
            nesting_depth,
            killed,
            AntigravitySummaryRow {
                conversation_id,
                raw_summary,
                has_waiting_steps,
                non_top_level,
                spawner_conversation_id,
                project_key,
                updated_at_ms,
                status,
                title,
                step_count,
                workspace_uris,
            },
        ))
    })?;

    for item in iter {
        let (parent_id, nesting_depth, killed, r) = item?;
        // Skip subagent and killed conversations cleanly across both App and CLI DB schemas.
        if r.non_top_level == Some(true)
            || nesting_depth.unwrap_or(0) > 0
            || killed.unwrap_or(0) != 0
        {
            continue;
        }
        if r.spawner_conversation_id
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || parent_id.as_deref().is_some_and(|s| !s.trim().is_empty())
        {
            continue;
        }
        rows.push(r);
    }

    Ok(AntigravityDbSnapshot {
        schema_drift: false,
        has_waiting_steps_col: has_waiting_col,
        rows,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexThreadRow {
    pub thread_id: String,
    pub cwd: Option<String>,
    pub title: Option<String>,
    pub updated_at_ms: Option<i64>,
    pub status_hint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexThreadsSnapshot {
    pub schema_drift: bool,
    pub threads: Vec<CodexThreadRow>,
}

/// Reads active (non-archived) threads from Codex's `state_5.sqlite` using a short-lived
/// read-only connection (§3.1 & §5.2). Degrades to `schema_drift = true` on unexpected schema.
pub fn read_codex_threads_ro(path: &Path) -> Result<CodexThreadsSnapshot, StoreError> {
    let conn = open_external_readonly(path)?;
    let cols = table_columns(&conn, "threads")?;
    if cols.is_empty() || !cols.contains("id") {
        return Ok(CodexThreadsSnapshot {
            schema_drift: true,
            threads: Vec::new(),
        });
    }

    let cwd_expr = if cols.contains("cwd") { "cwd" } else { "NULL" };
    let title_expr = if cols.contains("title") {
        "title"
    } else if cols.contains("name") {
        "name"
    } else {
        "NULL"
    };
    let updated_expr = if cols.contains("updated_at_ms") {
        "updated_at_ms"
    } else if cols.contains("updated_at") {
        "updated_at"
    } else {
        "NULL"
    };
    let archived_expr = if cols.contains("archived") {
        "archived"
    } else {
        "0"
    };
    let status_expr = if cols.contains("status") {
        "status"
    } else if cols.contains("state") {
        "state"
    } else {
        "NULL"
    };
    let attached_parent_expr = if cols.contains("attached_thread_parent_id") {
        "attached_thread_parent_id"
    } else {
        "NULL"
    };

    let sql = format!(
        "SELECT id, {cwd_expr}, {title_expr}, {updated_expr}, {archived_expr}, {status_expr}, {attached_parent_expr} \
         FROM threads ORDER BY {updated_expr} DESC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut threads = Vec::new();
    let iter = stmt.query_map([], |row| {
        let thread_id: String = row.get(0)?;
        let cwd: Option<String> = row.get(1)?;
        let title: Option<String> = row.get(2)?;
        let updated_at_ms = parse_sqlite_timestamp_ms(row.get_ref(3)?);
        let archived: i64 = row.get::<_, Option<i64>>(4)?.unwrap_or(0);
        let status_hint: Option<String> = row.get(5)?;
        let attached_parent: Option<String> = row.get(6)?;
        Ok((
            archived != 0 || attached_parent.as_deref().is_some_and(|s| !s.trim().is_empty()),
            CodexThreadRow {
                thread_id,
                cwd,
                title,
                updated_at_ms,
                status_hint,
            },
        ))
    })?;

    for item in iter {
        let (is_archived, row) = item?;
        if !is_archived && !row.thread_id.trim().is_empty() {
            threads.push(row);
        }
    }

    Ok(CodexThreadsSnapshot {
        schema_drift: false,
        threads,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn antigravity_ro_handles_both_app_and_cli_schemas_and_drift() {
        let td = tempfile::tempdir().unwrap();

        // App 2.43.1 real schema (TEXT `last_modified_time`, `parent_conversation_id`, `nesting_depth`, `killed`, `workspace_uris`)
        let app_db = td.path().join("app.db");
        {
            let conn = Connection::open(&app_db).unwrap();
            conn.execute_batch(
                "CREATE TABLE conversation_summaries (
                    conversation_id TEXT PRIMARY KEY,
                    title TEXT,
                    step_count INTEGER,
                    last_modified_time datetime,
                    workspace_uris TEXT,
                    status TEXT,
                    project_id TEXT,
                    parent_conversation_id TEXT,
                    nesting_depth INTEGER,
                    killed numeric,
                    raw_summary BLOB
                );
                INSERT INTO conversation_summaries VALUES ('conv-1', 'Main task', 42, '2026-12-25 08:46:06.552616+00:00', '[\"file:///work/app\"]', 'CASCADE_RUN_STATUS_RUNNING', 'proj-uuid-1', '', 0, 0, X'010203');
                INSERT INTO conversation_summaries VALUES ('conv-sub', 'Subagent', 3, '2026-12-25 08:46:07+00:00', '[\"file:///work/app\"]', 'CASCADE_RUN_STATUS_RUNNING', 'proj-uuid-1', 'conv-1', 1, 0, X'010203');
                INSERT INTO conversation_summaries VALUES ('conv-killed', 'Killed', 5, '2026-12-25 08:46:08+00:00', '[\"file:///work/app\"]', 'CASCADE_RUN_STATUS_RUNNING', 'proj-uuid-1', '', 0, 1, X'010203');",
            )
            .unwrap();
        }
        let snap_app = read_antigravity_summaries_ro(&app_db).unwrap();
        assert!(!snap_app.schema_drift);
        assert!(!snap_app.has_waiting_steps_col);
        assert_eq!(snap_app.rows.len(), 1);
        assert_eq!(snap_app.rows[0].conversation_id, "conv-1");
        assert_eq!(snap_app.rows[0].raw_summary, vec![1, 2, 3]);
        assert_eq!(snap_app.rows[0].title.as_deref(), Some("Main task"));
        assert_eq!(snap_app.rows[0].step_count, Some(42));
        assert!(snap_app.rows[0].updated_at_ms.is_some());
        assert_eq!(snap_app.rows[0].workspace_uris, vec!["file:///work/app"]);
        assert!(snap_app.rows[0].is_active_for_watch());

        // CLI schema (with `has_waiting_steps`, `non_top_level`, `spawner_conversation_id`)
        let cli_db = td.path().join("cli.db");
        {
            let conn = Connection::open(&cli_db).unwrap();
            conn.execute_batch(
                "CREATE TABLE conversation_summaries (
                    conversation_id TEXT PRIMARY KEY,
                    raw_summary BLOB NOT NULL,
                    has_waiting_steps INTEGER NOT NULL,
                    non_top_level INTEGER NOT NULL,
                    spawner_conversation_id TEXT
                );
                INSERT INTO conversation_summaries VALUES ('cli-top', X'0405', 1, 0, '');
                INSERT INTO conversation_summaries VALUES ('cli-sub', X'0607', 1, 1, 'cli-top');",
            )
            .unwrap();
        }
        let snap_cli = read_antigravity_summaries_ro(&cli_db).unwrap();
        assert!(!snap_cli.schema_drift);
        assert!(snap_cli.has_waiting_steps_col);
        assert_eq!(snap_cli.rows.len(), 1);
        assert_eq!(snap_cli.rows[0].conversation_id, "cli-top");
        assert_eq!(snap_cli.rows[0].has_waiting_steps, Some(true));

        // Schema drift DB
        let drift_db = td.path().join("drift.db");
        {
            let conn = Connection::open(&drift_db).unwrap();
            conn.execute_batch("CREATE TABLE unrelated (x INTEGER);")
                .unwrap();
        }
        let snap_drift = read_antigravity_summaries_ro(&drift_db).unwrap();
        assert!(snap_drift.schema_drift);
    }

    #[test]
    fn codex_ro_reads_active_threads_and_skips_archived() {
        let td = tempfile::tempdir().unwrap();
        let db = td.path().join("state_5.sqlite");
        {
            let conn = Connection::open(&db).unwrap();
            conn.execute_batch(
                "CREATE TABLE threads (
                    id TEXT PRIMARY KEY,
                    cwd TEXT,
                    title TEXT,
                    updated_at INTEGER,
                    archived INTEGER DEFAULT 0
                );
                INSERT INTO threads VALUES ('thr-live', '/work/app', 'Build feature', 1798173600, 0);
                INSERT INTO threads VALUES ('thr-arch', '/work/old', 'Old thread', 1798170000, 1);",
            )
            .unwrap();
        }
        let snap = read_codex_threads_ro(&db).unwrap();
        assert!(!snap.schema_drift);
        assert_eq!(snap.threads.len(), 1);
        assert_eq!(snap.threads[0].thread_id, "thr-live");
        assert_eq!(snap.threads[0].updated_at_ms, Some(1_798_173_600_000));
    }
}
