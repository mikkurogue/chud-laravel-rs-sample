use serde_json::json;
use std::io::Write;

/// Emit NDJSON to any sink that can consume this
/// For prd this will emit to `stdout`
/// Tests emit to a buffer
pub struct EventWriter<W: Write> {
    out: W,
    progress_every: u64,
    last_progress_rows: u64,
}

impl<W: Write> EventWriter<W> {
    pub fn new(out: W, progress_every: u64) -> Self {
        Self {
            out,
            progress_every,
            last_progress_rows: 0,
        }
    }

    pub fn started(&mut self, entity: &str, source_type: &str) -> std::io::Result<()> {
        self.write_line(&json!({
            "event": "copy started",
            "entity": entity,
            "source_type": source_type
        }))
    }

    pub fn progress(&mut self, rows_processed: u64, bytes_read: u64) -> std::io::Result<()> {
        if self.progress_every == 0 || rows_processed - self.last_progress_rows < self.progress_every {
            return Ok(());
        }
        self.last_progress_rows = rows_processed;
        self.write_line(&json!({
            "event": "progress",
            "rows_processed": rows_processed,
            "bytes_read": bytes_read,
        }))
    }

    pub fn completed(
        &mut self,
        rows_processed: u64,
        bytes_read: u64,
        duration_ms: u128,
        peak_rss_kib: Option<u64>,
    ) -> std::io::Result<()> {
        let mut event = json!({
            "event": "completed",
            "rows_processed": rows_processed,
            "bytes_read": bytes_read,
            "duration_ms": duration_ms,
        });
        if let Some(peak_rss_kib) = peak_rss_kib {
            event["peak_rss_kib"] = json!(peak_rss_kib);
        }
        self.write_line(&event)
    }

    pub fn failed(&mut self, error: &str, rows_processed: u64) -> std::io::Result<()> {
        self.write_line(&json!({
            "event": "failed",
            "error": error,
            "rows_processed": rows_processed,
        }))
    }

    fn write_line<T: serde::Serialize>(&mut self, value: &T) -> std::io::Result<()> {
        serde_json::to_writer(&mut self.out, value)?;
        self.out.write_all(b"\n")?;
        self.out.flush()
    }

    /// Consume the writer and return the sink (used by tests and embedders).
    pub fn into_inner(self) -> W {
        self.out
    }
}

/// tests for this as we want to ensure this writes as NDJSON
#[cfg(test)]
mod tests {
    use super::*;

    fn events(progress_every: u64) -> (EventWriter<Vec<u8>>, Vec<String>) {
        let writer = EventWriter::new(Vec::new(), progress_every);
        (writer, Vec::new())
    }

    fn lines(buffer: &[u8]) -> Vec<String> {
        String::from_utf8(buffer.to_vec())
            .expect("events are utf-8")
            .lines()
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn emits_the_full_lifecycle() {
        let mut events = EventWriter::new(Vec::new(), 10_000);
        events.started("shipments", "local").unwrap();
        events.progress(1, 100).unwrap(); // below threshold → suppressed
        events.progress(10_000, 9_000).unwrap();
        events.completed(20_000, 18_000, 1_234, Some(5_432)).unwrap();

        let parsed: Vec<serde_json::Value> = lines(&events.out)
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();

        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0]["event"], "copy started");
        assert_eq!(parsed[0]["entity"], "shipments");
        assert_eq!(parsed[1]["event"], "progress");
        assert_eq!(parsed[1]["rows_processed"], 10_000);
        assert_eq!(parsed[2]["event"], "completed");
        assert_eq!(parsed[2]["rows_processed"], 20_000);
        assert_eq!(parsed[2]["peak_rss_kib"], 5_432);
    }

    #[test]
    fn failure_carries_the_error_and_row_count() {
        let (mut events, _) = events(0);
        events.started("trips", "azure").unwrap();
        events.failed("database connection lost", 10_000).unwrap();

        let parsed: Vec<serde_json::Value> = lines(&events.out)
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();

        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[1]["event"], "failed");
        assert_eq!(parsed[1]["error"], "database connection lost");
        assert_eq!(parsed[1]["rows_processed"], 10_000);
    }

    #[test]
    fn progress_every_zero_disables_progress() {
        let (mut events, _) = events(0);
        events.progress(5, 5).unwrap();
        events.progress(10, 10).unwrap();
        assert!(lines(&events.out).is_empty());
    }
}
