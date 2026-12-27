//! A closed, local-only input for the built-in review task. Only the digest,
//! entry count and completed summary are intended for the paired protocol.
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const FILE: &str = "project-checklist.json";
pub const MAX_BYTES: usize = 16 * 1024;
pub const MAX_ITEMS: usize = 1024;
pub const MODEL_MAX_ITEMS: usize = 16;
pub const MODEL_MAX_VALUE: u32 = 99;
const MAX_VALUE: u64 = 1_000_000;

#[derive(Clone, Eq, PartialEq)]
pub struct Checklist {
    items: Vec<u32>,
}

impl std::fmt::Debug for Checklist {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Checklist")
            .field("count", &self.len())
            .finish_non_exhaustive()
    }
}

impl Checklist {
    /// Keep raw input off the wire. In particular, serde's positional form
    /// for a struct (an array) is not an alternate checklist format.
    pub fn parse(bytes: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Input {
            version: u8,
            items: Vec<u32>,
        }
        if bytes.len() > MAX_BYTES || bytes.trim_ascii_start().first() != Some(&b'{') {
            return None;
        }
        let input: Input = serde_json::from_slice(bytes).ok()?;
        if input.version != 1
            || !(1..=MAX_ITEMS).contains(&input.items.len())
            || input.items.iter().any(|&v| u64::from(v) > MAX_VALUE)
        {
            return None;
        }
        Some(Self { items: input.items })
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Only the separate subscription grant permits this bounded synthetic
    /// input to be included in one model request. V3 remains entirely local.
    pub fn model_items(&self) -> Option<&[u32]> {
        ((1..=MODEL_MAX_ITEMS).contains(&self.len())
            && self.items.iter().all(|&v| v <= MODEL_MAX_VALUE))
        .then_some(self.items.as_slice())
    }

    /// Logical identity ignores JSON spacing and key order, but includes the
    /// exact sequence and all repetitions under this particular task version.
    pub fn digest(&self) -> String {
        crate::sha256_hex(
            &serde_json::to_vec(&("project-checklist-v1", 1_u8, &self.items))
                .expect("bounded integer checklist"),
        )
    }

    /// One local computation with no I/O. Even 1024 maximal squares fit u64.
    pub fn run(&self) -> Summary {
        let mut distinct = BTreeSet::new();
        let mut sum = 0;
        let mut sum_squares = 0;
        for &item in &self.items {
            distinct.insert(item);
            let v = u64::from(item);
            sum += v;
            sum_squares += v * v;
        }
        Summary {
            count: self.len(),
            distinct: distinct.len(),
            sum,
            sum_squares,
        }
    }

    /// Independently verify the returned totals against the manager's frozen
    /// input by grouping equal values. Checking a report never calls the worker.
    pub fn verifies(&self, result: &Summary) -> bool {
        if !result.valid() || result.count != self.len() {
            return false;
        }
        let mut sorted = self.items.clone();
        sorted.sort_unstable();
        let (mut distinct, mut sum, mut sum_squares) = (0, 0, 0);
        for group in sorted.chunk_by(|a, b| a == b) {
            let value = u64::from(group[0]);
            let subtotal = value * group.len() as u64;
            distinct += 1;
            sum += subtotal;
            sum_squares += value * subtotal;
        }
        (distinct, sum, sum_squares) == (result.distinct, result.sum, result.sum_squares)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Summary {
    pub count: usize,
    pub distinct: usize,
    pub sum: u64,
    pub sum_squares: u64,
}

impl Summary {
    /// Check the bounds of an untrusted report before doing arithmetic.
    /// This does not associate a report with any particular execution.
    pub fn valid(&self) -> bool {
        if !(1..=MAX_ITEMS).contains(&self.count) || !(1..=self.count).contains(&self.distinct) {
            return false;
        }
        let n = self.count as u64;
        let d = self.distinct as u64;
        let min = d * (d - 1) / 2;
        if !(min..=n * MAX_VALUE - min).contains(&self.sum)
            || self.sum_squares > self.sum * MAX_VALUE
            || self.sum_squares % 2 != self.sum % 2
        {
            return false;
        }
        let total = n * self.sum_squares;
        let square = self.sum * self.sum;
        if d == 1 {
            total == square && self.sum.is_multiple_of(n)
        } else {
            total > square && self.sum_squares <= square
        }
    }
}

#[cfg(test)]
mod tests;
