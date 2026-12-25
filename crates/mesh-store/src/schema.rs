use rusqlite::Connection;

use crate::StoreError;

pub const MIN_SQLITE_VERSION_NUMBER: i32 = 3_053_002;

pub fn configure_and_migrate(conn: &Connection) -> Result<(), StoreError> {
    let ver = rusqlite::version_number();
    if ver < MIN_SQLITE_VERSION_NUMBER {
        return Err(StoreError::SqliteVersionTooOld {
            found: rusqlite::version().to_owned(),
            min: "3.53.2".into(),
        });
    }

    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = FULL;
        PRAGMA busy_timeout = 5000;
        PRAGMA secure_delete = ON;
        PRAGMA foreign_keys = ON;
        PRAGMA wal_autocheckpoint = 1000;

        CREATE TABLE IF NOT EXISTS runtime_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            paused INTEGER NOT NULL DEFAULT 0,
            pause_epoch INTEGER NOT NULL DEFAULT 0,
            updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS seen_nonces (
            from_host TEXT NOT NULL,
            nonce TEXT NOT NULL,
            expires_at_ms INTEGER NOT NULL,
            PRIMARY KEY (from_host, nonce)
        );
        CREATE INDEX IF NOT EXISTS idx_seen_nonces_exp ON seen_nonces (expires_at_ms);

        CREATE TABLE IF NOT EXISTS outbound_messages (
            msg_id TEXT PRIMARY KEY,
            caller_address TEXT NOT NULL,
            op_type TEXT NOT NULL,
            idempotency_key TEXT,
            fingerprint TEXT NOT NULL,
            thread_chain_id TEXT NOT NULL,
            reply_to TEXT,
            from_address TEXT NOT NULL,
            to_address TEXT NOT NULL,
            to_host TEXT NOT NULL,
            budget_grant INTEGER NOT NULL CHECK (budget_grant >= 0),
            state TEXT NOT NULL,
            reason TEXT,
            turn_id TEXT,
            bound_session_address TEXT,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            expires_at_ms INTEGER NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_outbound_idem
            ON outbound_messages (caller_address, op_type, idempotency_key)
            WHERE idempotency_key IS NOT NULL;

        CREATE TABLE IF NOT EXISTS inbound_messages (
            from_host TEXT NOT NULL,
            msg_id TEXT NOT NULL,
            op_type TEXT NOT NULL,
            idempotency_key TEXT,
            fingerprint TEXT NOT NULL,
            thread_chain_id TEXT NOT NULL,
            reply_to TEXT,
            from_address TEXT NOT NULL,
            to_address TEXT NOT NULL,
            budget_grant INTEGER NOT NULL CHECK (budget_grant >= 0),
            state TEXT NOT NULL,
            reason TEXT,
            turn_id TEXT,
            bound_session_address TEXT,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            expires_at_ms INTEGER NOT NULL,
            PRIMARY KEY (from_host, msg_id)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_inbound_idem
            ON inbound_messages (from_address, op_type, idempotency_key)
            WHERE idempotency_key IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_inbound_msg_id ON inbound_messages (msg_id);

        CREATE TABLE IF NOT EXISTS chain_budgets (
            thread_chain_id TEXT NOT NULL,
            session_address TEXT NOT NULL,
            local_remaining INTEGER NOT NULL CHECK (local_remaining >= 0),
            updated_at_ms INTEGER NOT NULL,
            PRIMARY KEY (thread_chain_id, session_address)
        );

        CREATE TABLE IF NOT EXISTS pending_session_budgets (
            msg_id TEXT PRIMARY KEY,
            thread_chain_id TEXT NOT NULL,
            budget_grant INTEGER NOT NULL CHECK (budget_grant >= 0),
            state TEXT NOT NULL CHECK (state IN ('pending', 'frozen', 'bound', 'retired')),
            bound_session_address TEXT,
            updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS rate_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            scope_kind TEXT NOT NULL,
            scope_key TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_rate_events_lookup
            ON rate_events (scope_kind, scope_key, created_at_ms);

        CREATE TABLE IF NOT EXISTS pickup_replies (
            reply_id TEXT PRIMARY KEY,
            parent_msg_id TEXT NOT NULL,
            owner_address TEXT NOT NULL,
            from_address TEXT NOT NULL,
            text_payload TEXT,
            state TEXT NOT NULL CHECK (state IN ('stored', 'fetched', 'acknowledged', 'expired')),
            created_at_ms INTEGER NOT NULL,
            expires_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_pickup_owner ON pickup_replies (owner_address, state);

        CREATE TABLE IF NOT EXISTS watch_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_identity TEXT NOT NULL,
            host TEXT NOT NULL,
            client TEXT NOT NULL,
            event_kind TEXT NOT NULL,
            notify_status TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL
        );
        ",
    )?;

    conn.execute(
        "INSERT OR IGNORE INTO runtime_meta (id, paused, pause_epoch, updated_at_ms) VALUES (1, 0, 0, 0)",
        [],
    )?;

    Ok(())
}
