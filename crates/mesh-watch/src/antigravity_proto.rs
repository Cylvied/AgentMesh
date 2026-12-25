use std::collections::{HashMap, HashSet};

use mesh_protocol::{ApprovalKind, CapabilityStatus, ClientKind, ReasonCode};

use crate::{ApprovalSource, WatchEngine, WatchEvent, WatchEventKind};

const MAX_PROTO_DEPTH: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityWaitingInteraction {
    pub step_index: u32,
    pub variant: u32,
    pub kind: WatchEventKind,
}

impl AntigravityWaitingInteraction {
    pub fn interaction_id(&self) -> String {
        format!("agy:{}:{}", self.step_index, self.variant)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AntigravitySummaryDecode {
    pub title: Option<String>,
    pub step_count: Option<u32>,
    pub status: Option<u64>,
    pub waiting_interactions: Vec<AntigravityWaitingInteraction>,
    pub schema_drift: bool,
    pub unknown_variants: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum WireField<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Result<u64, ()> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    for _ in 0..10 {
        if *pos >= buf.len() {
            return Err(());
        }
        let byte = buf[*pos];
        *pos += 1;
        if shift == 63 && byte > 1 {
            return Err(());
        }
        result |= ((byte & 0x7f) as u64) << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    Err(())
}

fn parse_wire_fields(buf: &[u8]) -> Result<Vec<(u32, WireField<'_>)>, ()> {
    let mut pos = 0usize;
    let mut out = Vec::new();
    while pos < buf.len() {
        let tag = read_varint(buf, &mut pos)?;
        let field_num = u32::try_from(tag >> 3).map_err(|_| ())?;
        if field_num == 0 {
            return Err(());
        }
        let wire_type = (tag & 0x07) as u8;
        let val = match wire_type {
            0 => WireField::Varint(read_varint(buf, &mut pos)?),
            1 => {
                if pos + 8 > buf.len() {
                    return Err(());
                }
                let arr: [u8; 8] = buf[pos..pos + 8].try_into().map_err(|_| ())?;
                pos += 8;
                WireField::Fixed64(u64::from_le_bytes(arr))
            }
            2 => {
                let len = usize::try_from(read_varint(buf, &mut pos)?).map_err(|_| ())?;
                let end = pos.checked_add(len).ok_or(())?;
                if end > buf.len() {
                    return Err(());
                }
                let slice = &buf[pos..end];
                pos = end;
                WireField::Bytes(slice)
            }
            5 => {
                if pos + 4 > buf.len() {
                    return Err(());
                }
                let arr: [u8; 4] = buf[pos..pos + 4].try_into().map_err(|_| ())?;
                pos += 4;
                WireField::Fixed32(u32::from_le_bytes(arr))
            }
            _ => return Err(()),
        };
        out.push((field_num, val));
    }
    Ok(out)
}

/// Classifies an Antigravity `RequestedInteraction` protobuf oneof variant field tag (§7.1).
/// Verified against embedded Antigravity App protobuf descriptors:
/// - `{20, 22}` (`elicitation`, `ask_question`) -> `QuestionRequired`
/// - `{2, 3, 4, 5, 7, 8, 9, 13, 14, 15, 16, 17, 18, 19, 21, 23}` -> `ApprovalRequired(...)`
/// - Any unknown tag -> `None` (caller ignores item and marks `Unavailable(SchemaDrift)`).
pub fn classify_antigravity_interaction_variant(variant: u32) -> Option<WatchEventKind> {
    match variant {
        20 | 22 => Some(WatchEventKind::QuestionRequired),
        2 | 21 => Some(WatchEventKind::ApprovalRequired(
            ApprovalKind::CommandExecution,
        )),
        3..=5 => Some(WatchEventKind::ApprovalRequired(ApprovalKind::FileChange)),
        7..=9 | 13..=19 | 23 => Some(WatchEventKind::ApprovalRequired(ApprovalKind::Permission)),
        _ => None,
    }
}

fn decode_requested_interaction(
    bytes: &[u8],
    step_index: u32,
    out: &mut AntigravitySummaryDecode,
) {
    let Ok(fields) = parse_wire_fields(bytes) else {
        out.schema_drift = true;
        return;
    };
    if fields.is_empty() {
        return;
    }
    // RequestedInteraction is a protobuf oneof whose active variant payload is a submessage (wire type 2).
    if fields.len() != 1 {
        out.schema_drift = true;
        return;
    }
    let (variant, val) = &fields[0];
    if !matches!(val, WireField::Bytes(_)) {
        out.schema_drift = true;
        return;
    }
    match classify_antigravity_interaction_variant(*variant) {
        Some(kind) => out.waiting_interactions.push(AntigravityWaitingInteraction {
            step_index,
            variant: *variant,
            kind,
        }),
        None => {
            out.schema_drift = true;
            out.unknown_variants.push(*variant);
        }
    }
}

/// Decodes a `CortexStep` message: ONLY steps with `Step.status (field 4) == 9` (`WAITING`)
/// and a `requested_interaction` submessage at field 56 represent user-facing waits.
/// Auto-running steps (`status != 9`) or waiting steps without field 56 are cleanly ignored.
fn decode_cortex_step(bytes: &[u8], step_index: u32, out: &mut AntigravitySummaryDecode) {
    let Ok(fields) = parse_wire_fields(bytes) else {
        out.schema_drift = true;
        return;
    };
    let mut step_status: Option<u64> = None;
    let mut requested_interaction: Option<&[u8]> = None;
    for (fnum, val) in fields {
        match (fnum, val) {
            (4, WireField::Varint(st)) => step_status = Some(st),
            (56, WireField::Bytes(ri_bytes)) => requested_interaction = Some(ri_bytes),
            (56, _) => out.schema_drift = true,
            _ => {}
        }
    }
    if step_status != Some(9) {
        return;
    }
    if let Some(ri_bytes) = requested_interaction {
        decode_requested_interaction(ri_bytes, step_index, out);
    }
}

/// Decodes `CascadeTrajectorySummary.waiting_steps` (field 8):
/// Official verified protobuf layout is `StepWithIndex { step = 1 (bytes), index = 2 (varint) }`.
fn decode_waiting_step_entry(
    bytes: &[u8],
    fallback_idx: u32,
    depth: usize,
    out: &mut AntigravitySummaryDecode,
) {
    if depth >= MAX_PROTO_DEPTH {
        out.schema_drift = true;
        return;
    }
    let Ok(fields) = parse_wire_fields(bytes) else {
        out.schema_drift = true;
        return;
    };

    // Official `StepWithIndex`: field 1 = CortexStep (bytes), field 2 = step index (varint).
    let mut step_bytes: Option<&[u8]> = None;
    let mut step_index: Option<u32> = None;
    for (fnum, val) in &fields {
        match (*fnum, val) {
            (1, WireField::Bytes(b)) => step_bytes = Some(b),
            (2, WireField::Varint(idx)) => step_index = u32::try_from(*idx).ok(),
            _ => {}
        }
    }
    if let Some(inner) = step_bytes {
        decode_cortex_step(inner, step_index.unwrap_or(fallback_idx), out);
        return;
    }

    // Fallback: direct `CortexStep` containing field 4 / field 56 directly.
    let has_direct_step_fields = fields.iter().any(|(f, _)| *f == 4 || *f == 56);
    if has_direct_step_fields {
        decode_cortex_step(bytes, fallback_idx, out);
    }
}

/// Decodes an Antigravity `conversation_summaries.db` `raw_summary` protobuf blob (§7.1).
/// Never panics on malformed input; flags `schema_drift = true` on invalid wire types or unknown variants.
pub fn decode_antigravity_raw_summary(bytes: &[u8]) -> AntigravitySummaryDecode {
    let mut out = AntigravitySummaryDecode::default();
    if bytes.is_empty() || bytes.len() > 1024 * 1024 {
        return out;
    }
    let Ok(fields) = parse_wire_fields(bytes) else {
        out.schema_drift = true;
        return out;
    };

    let mut waiting_ordinal: u32 = 0;
    for (fnum, val) in fields {
        match (fnum, val) {
            (1, WireField::Bytes(s)) => {
                if let Ok(utf8) = std::str::from_utf8(s) {
                    if !utf8.trim().is_empty() {
                        out.title = Some(utf8.to_owned());
                    }
                }
            }
            (2, WireField::Varint(n)) => {
                out.step_count = u32::try_from(n).ok();
            }
            // Top-level run status observed in live `conversation_summaries.db` (1=IDLE, 2=RUNNING).
            (5, WireField::Varint(st)) => {
                out.status = Some(st);
            }
            (8, WireField::Bytes(step_bytes)) => {
                decode_waiting_step_entry(step_bytes, waiting_ordinal, 0, &mut out);
                waiting_ordinal = waiting_ordinal.saturating_add(1);
            }
            (8, _) => {
                out.schema_drift = true;
            }
            _ => {}
        }
    }
    out
}

/// Input row fed into `AntigravitySummaryTracker` from read-only `conversation_summaries.db`.
#[derive(Debug, Clone)]
pub struct AntigravityRawRow {
    pub conversation_id: String,
    pub raw_summary: Vec<u8>,
    pub has_waiting_steps: Option<bool>,
    pub project_key: Option<String>,
    /// True when SQL `status` is `CASCADE_RUN_STATUS_RUNNING`/`CASCADE_RUN_STATUS_BUSY` (or absent).
    pub is_active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityPollReport {
    pub baseline_seeded: usize,
    pub new_events_ingested: usize,
    pub cleared_waits: usize,
    pub schema_drift: bool,
}

/// Stateful snapshot tracker for Antigravity `conversation_summaries.db` (§7.1 & §7.2):
/// - Seeds pre-existing waiting interactions on startup without replaying old notifications.
/// - Emits `agy:{step_index}:{variant}` on newly appearing waiting steps.
/// - Calls `clear_session_waits` when a `(step_index, variant)` disappears from the snapshot.
#[derive(Default)]
pub struct AntigravitySummaryTracker {
    initialized: bool,
    active_by_conv: HashMap<String, HashSet<(u32, u32)>>,
    last_schema_drift: bool,
}

impl AntigravitySummaryTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn watch_capability(&self, db_readable: bool) -> CapabilityStatus {
        if !db_readable || self.last_schema_drift {
            CapabilityStatus::Unavailable(ReasonCode::SchemaDrift)
        } else {
            CapabilityStatus::Supported
        }
    }

    pub fn reconcile_snapshot(
        &mut self,
        host: &str,
        host_label: &str,
        rows: &[AntigravityRawRow],
        watch: &mut WatchEngine,
        now_ms: i64,
    ) -> AntigravityPollReport {
        let mut next_active: HashMap<String, HashSet<(u32, u32)>> = HashMap::new();
        let mut decoded_events: Vec<(String, Option<String>, AntigravityWaitingInteraction)> =
            Vec::new();
        let mut any_drift = false;

        for row in rows {
            if !row.is_active || row.raw_summary.is_empty() || row.raw_summary.len() > 1024 * 1024 {
                continue;
            }
            // Fast-filter CLI rows where `has_waiting_steps == Some(false)`.
            if row.has_waiting_steps == Some(false) {
                continue;
            }
            let decoded = decode_antigravity_raw_summary(&row.raw_summary);
            if decoded.schema_drift {
                any_drift = true;
            }
            for wi in decoded.waiting_interactions {
                next_active
                    .entry(row.conversation_id.clone())
                    .or_default()
                    .insert((wi.step_index, wi.variant));
                decoded_events.push((row.conversation_id.clone(), row.project_key.clone(), wi));
            }
        }

        self.last_schema_drift = any_drift;
        let mut report = AntigravityPollReport {
            baseline_seeded: 0,
            new_events_ingested: 0,
            cleared_waits: 0,
            schema_drift: any_drift,
        };

        if !self.initialized {
            for (conv_id, project_key, wi) in decoded_events {
                let ev = WatchEvent {
                    host: host.to_owned(),
                    host_label: host_label.to_owned(),
                    client: ClientKind::Antigravity,
                    session_id: conv_id,
                    turn_id: format!("step-{}", wi.step_index),
                    interaction_id: wi.interaction_id(),
                    kind: wi.kind,
                    source: ApprovalSource::NativeReadOnly,
                    project_key,
                    interactive_surface: None,
                    event_ts_ms: now_ms,
                };
                watch.seed_baseline_waiting(ev);
                report.baseline_seeded += 1;
            }
            self.active_by_conv = next_active;
            self.initialized = true;
            return report;
        }

        // 1. Clear disappeared `(step_index, variant)` pairs.
        for (conv_id, prev_set) in &self.active_by_conv {
            let cur_set = next_active.get(conv_id);
            for &(step_index, variant) in prev_set {
                let still_present = cur_set.is_some_and(|s| s.contains(&(step_index, variant)));
                if !still_present {
                    let iid = format!("agy:{step_index}:{variant}");
                    watch.clear_session_waits(host, ClientKind::Antigravity, conv_id, Some(&iid));
                    report.cleared_waits += 1;
                }
            }
        }

        // 2. Emit newly appeared `(step_index, variant)` pairs.
        for (conv_id, project_key, wi) in decoded_events {
            let already_active = self
                .active_by_conv
                .get(&conv_id)
                .is_some_and(|s| s.contains(&(wi.step_index, wi.variant)));
            if !already_active {
                let ev = WatchEvent {
                    host: host.to_owned(),
                    host_label: host_label.to_owned(),
                    client: ClientKind::Antigravity,
                    session_id: conv_id,
                    turn_id: format!("step-{}", wi.step_index),
                    interaction_id: wi.interaction_id(),
                    kind: wi.kind,
                    source: ApprovalSource::NativeReadOnly,
                    project_key,
                    interactive_surface: None,
                    event_ts_ms: now_ms,
                };
                watch.ingest(ev);
                report.new_events_ingested += 1;
            }
        }

        self.active_by_conv = next_active;
        report
    }
}

/// Test/fixture encoder helper for protobuf wire-format generation.
#[cfg(test)]
pub(crate) mod test_proto_builder {
    pub fn push_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }

    pub fn push_tag(out: &mut Vec<u8>, field_num: u32, wire_type: u8) {
        push_varint(out, ((field_num as u64) << 3) | (wire_type as u64));
    }

    pub fn push_bytes_field(out: &mut Vec<u8>, field_num: u32, payload: &[u8]) {
        push_tag(out, field_num, 2);
        push_varint(out, payload.len() as u64);
        out.extend_from_slice(payload);
    }

    pub fn push_varint_field(out: &mut Vec<u8>, field_num: u32, val: u64) {
        push_tag(out, field_num, 0);
        push_varint(out, val);
    }

    pub fn build_summary_with_waiting_step(
        step_index: u32,
        variant: u32,
        step_status: u64,
    ) -> Vec<u8> {
        let mut req_interaction = Vec::new();
        push_bytes_field(&mut req_interaction, variant, b"opaque");

        let mut step = Vec::new();
        push_varint_field(&mut step, 4, step_status);
        push_bytes_field(&mut step, 56, &req_interaction);

        // Verified Antigravity `StepWithIndex`: field 1 = CortexStep (bytes), field 2 = index (varint).
        let mut step_with_index = Vec::new();
        push_bytes_field(&mut step_with_index, 1, &step);
        push_varint_field(&mut step_with_index, 2, step_index as u64);

        let mut summary = Vec::new();
        push_bytes_field(&mut summary, 1, b"Refactor auth");
        push_varint_field(&mut summary, 2, 5);
        push_varint_field(&mut summary, 5, 2); // RUNNING
        push_bytes_field(&mut summary, 8, &step_with_index);
        summary
    }
}

#[cfg(test)]
mod tests {
    use super::test_proto_builder::*;
    use super::*;
    use mesh_protocol::WatchConfig;
    use std::collections::BTreeMap;

    #[test]
    fn decodes_real_step_with_index_status_9_approval_and_question_variants() {
        // Approval (variant 21 -> CommandExecution) with verified StepWithIndex(step=1, index=2) and Step.status(4)==9
        let blob_app = build_summary_with_waiting_step(7, 21, 9);
        let d_app = decode_antigravity_raw_summary(&blob_app);
        assert!(!d_app.schema_drift);
        assert_eq!(d_app.title.as_deref(), Some("Refactor auth"));
        assert_eq!(d_app.step_count, Some(5));
        assert_eq!(d_app.status, Some(2));
        assert_eq!(d_app.waiting_interactions.len(), 1);
        assert_eq!(d_app.waiting_interactions[0].interaction_id(), "agy:7:21");
        assert_eq!(
            d_app.waiting_interactions[0].kind,
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution)
        );

        // Auto-running / completed step (status != 9) MUST NOT emit an interaction or schema_drift!
        let blob_running = build_summary_with_waiting_step(7, 21, 2);
        let d_running = decode_antigravity_raw_summary(&blob_running);
        assert!(!d_running.schema_drift);
        assert!(d_running.waiting_interactions.is_empty());

        // Question (variant 20 & 22 -> QuestionRequired)
        for qv in [20u32, 22u32] {
            let blob_q = build_summary_with_waiting_step(3, qv, 9);
            let d_q = decode_antigravity_raw_summary(&blob_q);
            assert!(!d_q.schema_drift);
            assert_eq!(d_q.waiting_interactions.len(), 1);
            assert_eq!(
                d_q.waiting_interactions[0].kind,
                WatchEventKind::QuestionRequired
            );
            assert_eq!(
                d_q.waiting_interactions[0].interaction_id(),
                format!("agy:3:{qv}")
            );
        }

        // Unknown variant (e.g. 99) -> ignored + SchemaDrift flagged!
        let blob_unk = build_summary_with_waiting_step(4, 99, 9);
        let d_unk = decode_antigravity_raw_summary(&blob_unk);
        assert!(d_unk.schema_drift);
        assert!(d_unk.waiting_interactions.is_empty());
        assert_eq!(d_unk.unknown_variants, vec![99]);

        // Corrupted wire bytes -> SchemaDrift flagged cleanly without panic!
        let d_corrupt = decode_antigravity_raw_summary(&[0xff, 0xff, 0xff, 0xff]);
        assert!(d_corrupt.schema_drift);
        assert!(d_corrupt.waiting_interactions.is_empty());
    }

    #[test]
    fn tracker_seeds_baseline_emits_new_and_clears_disappeared_waits() {
        let mut watch = WatchEngine::new(WatchConfig::default(), BTreeMap::new());
        let mut tracker = AntigravitySummaryTracker::new();

        // Startup baseline: pre-existing wait MUST be seeded without enqueueing a notification!
        let row_pre = AntigravityRawRow {
            conversation_id: "conv-1".into(),
            raw_summary: build_summary_with_waiting_step(2, 21, 9),
            has_waiting_steps: None,
            project_key: None,
            is_active: true,
        };
        let r0 = tracker.reconcile_snapshot("mac", "Mac", &[row_pre], &mut watch, 1000);
        assert_eq!(r0.baseline_seeded, 1);
        assert_eq!(watch.queued_len(), 0);
        assert_eq!(watch.active_wait_count(), 1);

        // Next poll: old wait disappears, new question wait appears!
        let row_new = AntigravityRawRow {
            conversation_id: "conv-1".into(),
            raw_summary: build_summary_with_waiting_step(3, 22, 9),
            has_waiting_steps: Some(true),
            project_key: None,
            is_active: true,
        };
        let r1 = tracker.reconcile_snapshot("mac", "Mac", &[row_new], &mut watch, 2000);
        assert_eq!(r1.cleared_waits, 1);
        assert_eq!(r1.new_events_ingested, 1);
        assert_eq!(watch.queued_len(), 1);
        assert_eq!(watch.active_wait_count(), 1);

        // Idle row clears the question wait cleanly!
        let row_idle = AntigravityRawRow {
            conversation_id: "conv-1".into(),
            raw_summary: build_summary_with_waiting_step(3, 22, 9),
            has_waiting_steps: Some(true),
            project_key: None,
            is_active: false,
        };
        let r2 = tracker.reconcile_snapshot("mac", "Mac", &[row_idle], &mut watch, 3000);
        assert_eq!(r2.cleared_waits, 1);
        assert_eq!(watch.active_wait_count(), 0);
        assert_eq!(tracker.watch_capability(true), CapabilityStatus::Supported);
    }
}
