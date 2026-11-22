//! Compact-JSON budget for an API execution.
//!
//! [`crate::Compiled::execute`] passes no budget, so a direct compiler result
//! is unchanged. The API runner passes [`ResultBudget::job`], the same 1 MiB
//! of compact `QueryResult` JSON that job completion stores. Each kind charges
//! that JSON as it appends a bucket, step, cohort or interval. A trends series
//! and a retention cohort reserve their compact JSON before the piece or its
//! next bucket or value is stored, and replace that reservation with the
//! finished element's charge, so the tree never holds the piece that crossed
//! the cap. The same account stops the row read. Completion still checks the
//! stored value. There is no separate wire cap: a breakdown dimension is
//! repeated on every bucket row and then stored once, so a wire bound either
//! rejects a legal result or fails to bound the expanded one.

use serde::Serialize;

/// Why an API execution stopped before returning the result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetError {
    /// Compact `QueryResult` JSON would exceed the job cap.
    ResultTooLarge,
}

/// Running compact-JSON account for one result.
///
/// `open` is the structural prefix (`{"series":[` and so on). Each charged
/// piece is one compact array element, with a comma after the first. `close`
/// is the suffix, including an optional sampling object. `used` is
/// `open + pieces + close`, which is the compact JSON length of the result
/// those pieces form.
#[derive(Debug, Clone, Copy)]
pub struct ResultBudget {
    limit: usize,
    open: usize,
    pieces: usize,
    close: usize,
    count: usize,
}

impl ResultBudget {
    /// `limit` is compact JSON bytes. `0` refuses every result.
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            open: 0,
            pieces: 0,
            close: 0,
            count: 0,
        }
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
        self.open + self.pieces + self.close
    }

    /// Opens the result. `prefix` is the compact text through the array's `[`.
    /// `suffix` is the compact text from the array's `]` through the end.
    pub fn begin(&mut self, prefix: &str, suffix: &str) -> Result<(), BudgetError> {
        self.open = prefix.len();
        self.close = suffix.len();
        self.pieces = 0;
        self.count = 0;
        self.fits()
    }

    /// Replaces the suffix, for a sampling object learned after the rows.
    pub fn set_suffix(&mut self, suffix: &str) -> Result<(), BudgetError> {
        self.close = suffix.len();
        self.fits()
    }

    /// Starts the next list of the same result. `boundary` is the fixed
    /// compact text from the previous list's `]` through this list's `[`: it
    /// joins the open structure and the element separator count restarts, so
    /// both lists stay on one account. A result with one list never calls it.
    pub fn next_list(&mut self, boundary: usize) -> Result<(), BudgetError> {
        self.open = self.open.saturating_add(boundary);
        self.count = 0;
        self.fits()
    }

    /// Charges one compact array element. The caller adds it only after `Ok`.
    pub fn charge<T: Serialize>(&mut self, piece: &T) -> Result<(), BudgetError> {
        let len = json_len(piece)?;
        let comma = usize::from(self.count > 0);
        let next = self.pieces.saturating_add(len).saturating_add(comma);
        if self.open.saturating_add(next).saturating_add(self.close) > self.limit {
            return Err(BudgetError::ResultTooLarge);
        }
        self.pieces = next;
        self.count += 1;
        Ok(())
    }

    /// Reserves `bytes` that are not yet a finished element. Used while a
    /// trends series or a retention cohort is still open, so its label or
    /// values are counted before they are stored. [`ResultBudget::release`]
    /// returns the reservation when the piece is charged as one element.
    pub fn reserve(&mut self, bytes: usize) -> Result<(), BudgetError> {
        let next = self.pieces.saturating_add(bytes);
        if self.open.saturating_add(next).saturating_add(self.close) > self.limit {
            return Err(BudgetError::ResultTooLarge);
        }
        self.pieces = next;
        Ok(())
    }

    /// Returns bytes reserved by [`ResultBudget::reserve`]. A release larger
    /// than the reservation clears it; the caller charges the finished piece
    /// next.
    pub fn release(&mut self, bytes: usize) {
        self.pieces = self.pieces.saturating_sub(bytes);
    }

    /// Charges the compact JSON of a finished value. Used when a result is one
    /// object rather than a list built piece by piece, and by tests that check
    /// a whole document against the cap.
    pub fn charge_json<T: Serialize>(&mut self, value: &T) -> Result<(), BudgetError> {
        let len = json_len(value)?;
        if len > self.limit {
            return Err(BudgetError::ResultTooLarge);
        }
        self.open = 0;
        self.pieces = len;
        self.close = 0;
        self.count = 1;
        Ok(())
    }

    fn fits(self) -> Result<(), BudgetError> {
        if self.used() > self.limit {
            Err(BudgetError::ResultTooLarge)
        } else {
            Ok(())
        }
    }
}

pub(super) fn json_len<T: Serialize>(value: &T) -> Result<usize, BudgetError> {
    let mut writer = LengthWriter { written: 0 };
    serde_json::to_writer(&mut writer, value).map_err(|_| BudgetError::ResultTooLarge)?;
    Ok(writer.written)
}

/// Counts bytes. Compact JSON has no early size signal, so a single piece is
/// written fully; the caller has not stored it yet.
struct LengthWriter {
    written: usize,
}

impl std::io::Write for LengthWriter {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.written = self.written.saturating_add(buffer.len());
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Suffix of a result whose only extra field is an optional sampling object.
pub fn sampling_suffix(sampling: &Option<crate::SamplingEstimate>) -> String {
    match sampling {
        Some(sampling) => {
            let mut suffix = String::from("],\"sampling\":");
            suffix.push_str(&serde_json::to_string(sampling).unwrap_or_default());
            suffix.push('}');
            suffix
        }
        None => "]}".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pieces_match_the_compact_document_and_stop_one_byte_over() {
        let pieces = [json!(1), json!("a\"b"), json!({"n": 1})];
        let document = json!({"series": pieces});
        let len = serde_json::to_vec(&document).unwrap().len();
        let mut exact = ResultBudget::new(len);
        exact.begin("{\"series\":[", "]}").unwrap();
        for piece in &pieces {
            exact.charge(piece).unwrap();
        }
        assert_eq!(exact.used(), len);
        let mut over = ResultBudget::new(len - 1);
        over.begin("{\"series\":[", "]}").unwrap();
        over.charge(&pieces[0]).unwrap();
        over.charge(&pieces[1]).unwrap();
        assert_eq!(over.charge(&pieces[2]), Err(BudgetError::ResultTooLarge));
        assert_eq!(over.used(), {
            let partial = json!({"series": [pieces[0].clone(), pieces[1].clone()]});
            serde_json::to_vec(&partial).unwrap().len()
        });
    }

    #[test]
    fn charge_json_matches_compact_length_and_stops_one_byte_over() {
        let value = json!({"label": "a\nb", "n": u64::MAX});
        let len = serde_json::to_vec(&value).unwrap().len();
        let mut exact = ResultBudget::new(len);
        exact.charge_json(&value).unwrap();
        assert_eq!(exact.used(), len);
        let mut over = ResultBudget::new(len - 1);
        assert_eq!(over.charge_json(&value), Err(BudgetError::ResultTooLarge));
        assert_eq!(over.used(), 0);
    }
}
