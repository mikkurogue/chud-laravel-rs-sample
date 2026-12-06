//! Ingest orchestration: the background worker and its pollable status.
//!
//! Runs are tracked in memory (`INGESTS`) — enough for a PoC where the same
//! process answers the poll; a restart loses history and in-flight work, which
//! is the documented trade-off of `task::background`.

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, LazyLock, Mutex};

use serde::Serialize;
use tokio::sync::watch;

use crate::services::events::EventWriter;
use crate::services::ingest_error::IngestError;
use crate::services::job::Job;
use crate::services::pg_copy::{self, Config, FileType, ImportStats};

/// Keep the last events for polling; progress on huge imports would otherwise
/// grow the buffer without bound.
const EVENT_TAIL_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    Running,
    Completed,
    Failed,
}

struct Run {
    contract_id: String,
    blob: String,
    file_type: FileType,
    state: State,
    events: EventSink,
    stats: Option<ImportStats>,
    error: Option<String>,
}

/// The registry the ingest endpoint writes and the status endpoint reads.
static INGESTS: LazyLock<Mutex<HashMap<String, Run>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// An in-memory NDJSON tail the `EventWriter` writes into while the pipeline
/// runs, so status polls can replay progress. Clonable so the registry and the
/// running `EventWriter` share one buffer.
#[derive(Default, Clone)]
pub struct EventSink(Arc<Mutex<Vec<u8>>>);

impl Write for EventSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.extend(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl EventSink {
    fn extend(&self, buf: &[u8]) {
        let mut events = self.0.lock().expect("event sink");
        events.extend_from_slice(buf);
        if events.len() > EVENT_TAIL_BYTES {
            // Drop whole lines from the front so the tail stays valid NDJSON.
            let skip = events.len() - EVENT_TAIL_BYTES;
            let cut = events[skip..]
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|offset| skip + offset + 1)
                .unwrap_or(events.len());
            events.drain(..cut);
        }
    }

    fn snapshot(&self) -> String {
        let events = self.0.lock().expect("event sink");
        String::from_utf8_lossy(&events).into_owned()
    }
}

/// What `GET /api/ingest/{id}` reports.
#[derive(Debug, Serialize)]
pub struct IngestStatus {
    pub ingest_id: String,
    pub contract_id: String,
    pub blob: String,
    pub file_type: &'static str,
    pub status: State,
    pub rows: Option<u64>,
    pub bytes_read: Option<u64>,
    pub peak_rss_kib: Option<u64>,
    pub duration_ms: Option<u128>,
    pub error: Option<String>,
    /// The NDJSON event tail (`started`/`progress`/`completed`/`failed`).
    pub events: String,
}

/// Start an ingest in the background. Returns immediately; the run progresses
/// while the caller (or `GET /api/ingest/{id}`) polls.
pub fn spawn(config: Config, job: Job) -> laravel::Result<String> {
    let ingest_id = uuid::Uuid::new_v4().to_string();
    let (blob, file_type) = (config.blob.clone(), config.file_type);

    INGESTS.lock().expect("ingest registry").insert(
        ingest_id.clone(),
        Run {
            contract_id: job.tenant_id.clone(),
            blob,
            file_type,
            state: State::Queued,
            events: EventSink::default(),
            stats: None,
            error: None,
        },
    );

    laravel::task::background({
        let ingest_id = ingest_id.clone();
        async move {
            let _ = run_background(&ingest_id, config, job).await;
            Ok(())
        }
    })?;

    Ok(ingest_id)
}

/// The background body: flip the run to running, execute the pipeline into its
/// event sink, then record the outcome.
async fn run_background(ingest_id: &str, config: Config, job: Job) {
    {
        let mut ingests = INGESTS.lock().expect("ingest registry");
        let Some(run) = ingests.get_mut(ingest_id) else {
            return;
        };
        run.state = State::Running;
    }

    let events = INGESTS
        .lock()
        .expect("ingest registry")
        .get(ingest_id)
        .map(|run| run.events.clone())
        .expect("run registered before running");
    let mut event_writer = EventWriter::new(events, config.report_every);
    let (cancel_tx, mut cancel_rx) = watch::channel(false);

    let outcome = pg_copy::run(&config, job, &mut event_writer, &mut cancel_rx).await;
    drop(cancel_tx);

    let mut ingests = INGESTS.lock().expect("ingest registry");
    let Some(run) = ingests.get_mut(ingest_id) else {
        return;
    };
    match outcome {
        Ok(stats) => {
            run.state = State::Completed;
            run.stats = Some(stats);
        }
        Err(error) => {
            run.state = State::Failed;
            run.error = Some(error.to_string());
        }
    }
}

/// Run an ingest to completion in the current task. Used by tests and any
/// caller that wants the stats directly.
pub async fn run_now(config: Config, job: Job) -> Result<ImportStats, IngestError> {
    let mut event_writer = EventWriter::new(Vec::new(), config.report_every);
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let result = pg_copy::run(&config, job, &mut event_writer, &mut cancel_rx).await;
    drop(cancel_tx);
    result
}

/// Snapshot one run for polling. `None` = unknown ingest id.
pub fn status(ingest_id: &str) -> Option<IngestStatus> {
    let ingests = INGESTS.lock().expect("ingest registry");
    let run = ingests.get(ingest_id)?;

    let (rows, bytes_read, peak_rss_kib, duration_ms) = run
        .stats
        .map(|stats| {
            (
                Some(stats.rows),
                Some(stats.bytes_read),
                stats.peak_rss_kib,
                Some(stats.duration.as_millis()),
            )
        })
        .unwrap_or((None, None, None, None));

    Some(IngestStatus {
        ingest_id: ingest_id.to_string(),
        contract_id: run.contract_id.clone(),
        blob: run.blob.clone(),
        file_type: run.file_type.as_str(),
        status: run.state,
        rows,
        bytes_read,
        peak_rss_kib,
        duration_ms,
        error: run.error.clone(),
        events: run.events.snapshot(),
    })
}
