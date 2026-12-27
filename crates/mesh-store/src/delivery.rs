//! Local, single-writer delivery receipt for the V4 partner. One private
//! database per enrolled profile. The project journal separately fences the
//! action. No claim or host call can be reconstructed from a receipt alone.
use crate::project::Error;
use mesh_protocol::{
    checklist::{Summary, MODEL_MAX_ITEMS, MODEL_MAX_VALUE},
    dispatch::Order,
    handoff::Side,
    project::{id, valid_id},
    project_view::digest,
    sha256_hex,
};
use rusqlite::{params, Connection, OpenFlags, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::{path::Path, time::Duration};

type Result<T> = std::result::Result<T, Error>;
const APP: i64 = 0x414d4434;
const SCHEMA: &str = "CREATE TABLE delivery(slot INTEGER PRIMARY KEY CHECK(slot=1), body TEXT NOT NULL CHECK(length(body)<=2048), checksum TEXT NOT NULL CHECK(length(checksum)=64)) STRICT";

/// Local query result. The host and turn fields contain only instance digests.
/// A claim is an upper bound on calls. An absent result is not proof of failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub message: String,
    pub host: String,
    pub claimed: bool,
    pub result: Option<Summary>,
    pub turn: Option<String>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
enum Stage {
    Reserved {},
    MayHaveRun {},
    Completed { turn: String, result: Summary },
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    action: String,
    tag: String,
    count: usize,
    message: String,
    host: String,
    stage: Stage,
}

impl Delivery {
    fn valid(&self) -> bool {
        valid_id(&self.action)
            && valid_id(&self.message)
            && self.message != self.action
            && digest(&self.tag)
            && digest(&self.host)
            && (1..=MODEL_MAX_ITEMS).contains(&self.count)
            && match &self.stage {
                Stage::Completed { turn, result } => {
                    let max = u64::from(MODEL_MAX_VALUE);
                    digest(turn)
                        && result.valid()
                        && result.count == self.count
                        && result.sum <= self.count as u64 * max
                        && result.sum_squares <= result.sum * max
                }
                _ => true,
            }
    }

    fn status(&self) -> Status {
        let (turn, result) = match &self.stage {
            Stage::Completed { turn, result } => (Some(turn.clone()), Some(*result)),
            _ => (None, None),
        };
        Status {
            message: self.message.clone(),
            host: self.host.clone(),
            claimed: !matches!(self.stage, Stage::Reserved {}),
            turn,
            result,
        }
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Slot {
    history: String,
    pin: String,
    delivery: Option<Delivery>,
}

impl Slot {
    fn encode(&self) -> Result<(String, String)> {
        let body = serde_json::to_string(self).map_err(|_| Error::Invalid)?;
        let sum = sha256_hex(format!("project-delivery-v4/{body}").as_bytes());
        Ok((body, sum))
    }
    fn load(db: &Connection) -> Result<Self> {
        let (body, checksum): (String, String) = db.query_row(
            "SELECT body, checksum FROM delivery WHERE slot=1
             AND length(CAST(body AS BLOB)) <= 2048 AND length(CAST(checksum AS BLOB)) = 64",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let slot: Slot = serde_json::from_str(&body).map_err(|_| Error::Invalid)?;
        if slot.encode()? != (body, checksum)
            || !digest(&slot.history)
            || !digest(&slot.pin)
            || slot.delivery.as_ref().is_some_and(|d| !d.valid())
        {
            return Err(Error::Invalid);
        }
        Ok(slot)
    }
}

pub struct Outbox {
    db: Connection,
    slot: Slot,
    version: i64,
}

fn separate_message(order: &Order, message: &str) -> bool {
    ![&order.task, &order.run, &order.action, &order.worker]
        .into_iter()
        .any(|s| s == message)
}

fn version(db: &Connection) -> Result<i64> {
    Ok(db.query_row("PRAGMA data_version", [], |row| row.get(0))?)
}

impl Outbox {
    /// The platform publishes the empty file privately. Neither entry point
    /// can create a missing file or silently adopt an existing schema.
    pub fn create(path: &Path, history: &str, pin: &str) -> Result<Self> {
        Self::connect(path, history, pin, true)
    }

    pub fn open(path: &Path, history: &str, pin: &str) -> Result<Self> {
        Self::connect(path, history, pin, false)
    }

    fn connect(path: &Path, history: &str, pin: &str, fresh: bool) -> Result<Self> {
        if rusqlite::version_number() < crate::schema::MIN_SQLITE_VERSION_NUMBER
            || !digest(history)
            || !digest(pin)
            || (path.metadata().map_err(|_| Error::Invalid)?.len() == 0) != fresh
        {
            return Err(Error::Invalid);
        }
        let mut db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.busy_timeout(Duration::from_millis(350))?;
        db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;")?;
        let mode = if fresh {
            "PRAGMA journal_mode=WAL"
        } else {
            "PRAGMA journal_mode"
        };
        if db.query_row(mode, [], |r| r.get::<_, String>(0))? != "wal" {
            return Err(Error::Invalid);
        }
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let number = |sql| tx.query_row(sql, [], |r| r.get::<_, i64>(0));
        if fresh {
            if number("PRAGMA application_id")? != 0
                || number("PRAGMA user_version")? != 0
                || number("SELECT count(*) FROM sqlite_schema")? != 0
            {
                return Err(Error::Invalid);
            }
            tx.execute_batch(&format!(
                "PRAGMA application_id={APP}; PRAGMA user_version=1; {SCHEMA};"
            ))?;
            let (body, checksum) = Slot {
                history: history.to_owned(),
                pin: pin.to_owned(),
                delivery: None,
            }
            .encode()?;
            tx.execute(
                "INSERT INTO delivery VALUES (1,?1,?2)",
                params![body, checksum],
            )?;
        }
        if number("PRAGMA synchronous")? != 2
            || number("PRAGMA application_id")? != APP
            || number("PRAGMA user_version")? != 1
            || number("SELECT count(*) FROM sqlite_schema")? != 1
            || tx.query_row(
                "SELECT sql FROM sqlite_schema WHERE type='table' AND name='delivery'",
                [],
                |r| r.get::<_, String>(0),
            )? != SCHEMA
            || tx.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))? != "ok"
            || number("SELECT count(*) FROM delivery")? != 1
        {
            return Err(Error::Invalid);
        }
        let slot = Slot::load(&tx)?;
        if slot.history != history || slot.pin != pin {
            return Err(Error::Denied);
        }
        let version = version(&tx)?;
        tx.commit()?;
        Ok(Self { db, slot, version })
    }

    /// Check the complete frozen order before revealing even an old receipt.
    fn get(&self, order: &Order) -> Result<Option<&Delivery>> {
        if !order.valid()
            || order.history != self.slot.history
            || order.from != Side::Origin
            || !order.input.codex
        {
            return Err(Error::Denied);
        }
        // A failure during COMMIT can make the on-disk value uncertain,
        // including a change on our own connection (invisible to data_version).
        if version(&self.db)? != self.version || Slot::load(&self.db)? != self.slot {
            return Err(Error::Invalid);
        }
        if let Some(d) = &self.slot.delivery {
            if d.action != order.action
                || d.tag != order.tag()
                || d.count != order.input.count
                || !separate_message(order, &d.message)
            {
                return Err(Error::Denied);
            }
        }
        Ok(self.slot.delivery.as_ref())
    }

    pub fn status(&self, order: &Order) -> Result<Option<Status>> {
        Ok(self.get(order)?.map(Delivery::status))
    }

    fn store(&mut self, delivery: Delivery, active: impl Fn() -> bool) -> Result<()> {
        if !delivery.valid() {
            return Err(Error::Denied);
        }
        let next = Slot {
            delivery: Some(delivery),
            ..self.slot.clone()
        };
        let (body, checksum) = next.encode()?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if version(&tx)? != self.version
            || Slot::load(&tx)? != self.slot
            || tx.execute(
                "UPDATE delivery SET body=?1, checksum=?2 WHERE slot=1",
                params![body, checksum],
            )? != 1
        {
            return Err(Error::Invalid);
        }
        if !active() {
            return Err(Error::Changed);
        }
        tx.commit()?;
        self.slot = next;
        Ok(())
    }

    /// Reserve one message for this action and this exact local host.
    pub fn reserve(&mut self, order: &Order, host: &str) -> Result<()> {
        if let Some(d) = self.get(order)? {
            return if d.host == host {
                Ok(())
            } else {
                Err(Error::Denied)
            };
        }
        let message = id();
        if !separate_message(order, &message) {
            return Err(Error::Invalid);
        }
        self.store(
            Delivery {
                action: order.action.clone(),
                tag: order.tag(),
                count: order.input.count,
                message,
                host: host.to_owned(),
                stage: Stage::Reserved {},
            },
            || true,
        )
    }

    /// Only a newly committed transition may let the coordinator proceed.
    /// The predicate is a final local gate, never an RPC or a host operation.
    pub fn claim(&mut self, order: &Order, host: &str, active: impl Fn() -> bool) -> Result<()> {
        let d = self
            .get(order)?
            .filter(|d| d.host == host)
            .ok_or(Error::Denied)?;
        if !matches!(d.stage, Stage::Reserved {}) || !active() {
            return Err(Error::Changed);
        }
        self.store(
            Delivery {
                stage: Stage::MayHaveRun {},
                ..d.clone()
            },
            active,
        )
    }

    pub fn complete(
        &mut self,
        order: &Order,
        host: &str,
        turn: &str,
        result: Summary,
    ) -> Result<()> {
        let d = self
            .get(order)?
            .filter(|d| d.host == host)
            .ok_or(Error::Denied)?;
        let stage = Stage::Completed {
            turn: turn.to_owned(),
            result,
        };
        if d.stage == stage {
            return Ok(());
        }
        if !matches!(d.stage, Stage::MayHaveRun {}) {
            return Err(Error::Changed);
        }
        self.store(Delivery { stage, ..d.clone() }, || true)
    }
}

#[cfg(test)]
mod tests;
