//! Compact-JSON budget for an API execution.
//!
//! [`crate::Compiled::execute`] passes no budget, so a direct compiler result
//! is unchanged. The API runner passes [`ResultBudget::job`], the same 1 MiB
//! of compact `QueryResult` JSON that job completion stores. After a kind
//! decodes and scales its rows, [`ResultBudget::charge_json`] writes that JSON
//! and stops at the cap, so an oversize result is refused before the runner
//! serializes it again. Completion still checks the stored value.
//!
//! The response body is bounded separately, by [`wire_allowance`], before the
//! row vector grows past what a legal result can contain.

use serde::Serialize;

/// Why an API execution stopped before returning the result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetError {
    /// Compact `QueryResult` JSON would exceed the job cap.
    ResultTooLarge,
}

/// Running compact-JSON account for one result.
#[derive(Debug, Clone, Copy)]
pub struct ResultBudget {
    limit: usize,
    used: usize,
}

impl ResultBudget {
    /// `limit` is compact JSON bytes. `0` refuses every result.
    pub fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    /// The async job success cap: 1 MiB of compact `QueryResult` JSON.
    pub fn job() -> Self {
        Self::new(1024 * 1024)
    }

    pub fn limit(self) -> usize {
        self.limit
    }

    /// Bytes charged so far. A fitting result's charge is its compact JSON length.
    pub fn used(self) -> usize {
        self.used
    }

    /// Charges the compact JSON of `value`, the `QueryResult` about to be
    /// returned. Writing stops at the cap, so an oversize value is refused
    /// without encoding the rest. A value that fits is exactly the size the
    /// completion call stores.
    pub fn charge_json<T: Serialize>(&mut self, value: &T) -> Result<(), BudgetError> {
        let mut writer = CapWriter {
            remaining: self.limit.saturating_sub(self.used),
            written: 0,
        };
        serde_json::to_writer(&mut writer, value).map_err(|_| BudgetError::ResultTooLarge)?;
        self.used += writer.written;
        Ok(())
    }
}

/// Writer that accepts at most `remaining` bytes.
struct CapWriter {
    remaining: usize,
    written: usize,
}

impl std::io::Write for CapWriter {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        if buffer.len() > self.remaining {
            return Err(std::io::Error::other("result exceeds the job result cap"));
        }
        self.remaining -= buffer.len();
        self.written += buffer.len();
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Wire allowance for one RowBinary response whose compact JSON fits `limit`.
///
/// A JSON string of `n` bytes is at least `n` RowBinary bytes, and the rest of
/// a result is structural. `4 * limit` covers a result whose JSON is mostly
/// escaped control characters (six JSON bytes per payload byte) with margin
/// for length prefixes. A larger body cannot become a success.
pub fn wire_allowance(limit: usize) -> usize {
    limit.saturating_mul(4).saturating_add(64 * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn charge_matches_compact_length_and_stops_one_byte_over() {
        let value = json!({"label": "a\"b\n\u{0000}", "n": u64::MAX, "items": [1, null, true]});
        let len = serde_json::to_vec(&value).unwrap().len();
        let mut exact = ResultBudget::new(len);
        exact.charge_json(&value).unwrap();
        assert_eq!(exact.used(), len);
        let mut over = ResultBudget::new(len - 1);
        assert_eq!(over.charge_json(&value), Err(BudgetError::ResultTooLarge));
        assert_eq!(over.used(), 0);
    }

    #[test]
    fn wire_allowance_covers_an_escaped_body_and_stays_bounded() {
        let limit = 1024 * 1024;
        let allowance = wire_allowance(limit);
        assert!(allowance > limit);
        assert!(allowance < 8 * 1024 * 1024);
    }
}
