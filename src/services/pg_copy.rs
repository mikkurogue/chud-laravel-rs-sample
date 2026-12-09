//! Ingest pipeline: Azure blob → (xlsx? libxcsv tee) → CSV parse → map →
//! `COPY FROM STDIN` → commit. Ported from `ingestr`.
//!
//! Memory profile: one blob range buffer, one CSV record, one encode buffer,
//! one COPY flush buffer, one 256 KiB conversion chunk, one 256 KiB staged
//! block, and for xlsx a 4-byte offset per shared string (the strings
//! themselves are spilled to a temp file). Every hand-off is a bounded channel, so a slow stage back-pressures
//! the previous one instead of growing memory; nothing accumulates.
//!
//! The xlsx path exists because `libxcsv` needs a `Read + Seek` input (the ZIP
//! central directory sits at the end of the file) and an HTTP body can't be
//! seeked. The raw workbook is committed to blob storage first, then re-read
//! through range GETs (seek = jump to another range) while `libxcsv` converts.
//! The conversion output is **teed**: each CSV chunk is staged into a
//! `{name}.csv` blob AND handed to the parser, so one pass does both. The
//! staged blob commits only when the conversion ran to completion.

use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};

use laravel::db::sqlx;
use laravel::db::sqlx::Connection;
use laravel::db::sqlx::postgres::Postgres;

use crate::config::services::Azure;
use crate::services::blob;
use crate::services::blob_reader::{self, BlobSource};
use crate::services::csv_reader::{self, ChannelReader, CsvParseConfig};
use crate::services::events::EventWriter;
use crate::services::ingest_error::IngestError;
use crate::services::job::Job;
use crate::services::mapping;
use crate::services::transform;

/// Flush COPY payload to the socket once the pending buffer passes this size.
const FLUSH_BYTES: usize = 256 * 1024;

/// Inflight records between the parser and the COPY writer. Bounded so a slow
/// database cannot let memory grow with file size; raise to 128 if this turns
/// out to be too low for database throughput.
const RECORD_CHANNEL_CAPACITY: usize = 64;

/// Byte chunks in flight between source and parser. tokio's bounded channel
/// has no rendezvous mode; 1 is the smallest buffer: the parser takes each
/// chunk before the next one is produced.
const CHUNK_CHANNEL_CAPACITY: usize = 1;

/// CSV chunks in flight between the libxcsv conversion thread and the tee.
const CONVERSION_CHANNEL_CAPACITY: usize = 2;

/// One conversion chunk handed to the tee (staged to Azure + fed to the parser).
const CONVERSION_CHUNK_BYTES: usize = 256 * 1024;

/// Everything one ingest run needs.
#[derive(Debug, Clone)]
pub struct Config {
    pub azure: Azure,
    /// Blob path of the raw uploaded file (the ingest input).
    pub blob: String,
    pub file_type: FileType,
    /// Worksheet to convert, xlsx only.
    pub sheet_index: usize,
    /// How libxcsv resolves the xlsx shared-string table. `Streaming` spills
    /// it to a temp file and keeps only a 4-byte offset per string in memory,
    /// so a huge string table can't blow up RSS.
    pub shared_strings: libxcsv::SharedStringsMode,
    /// Emit a progress event every N rows processed.
    pub report_every: u64,
    /// Abort when a single csv record exceeds this size in bytes, to prevent
    /// BUFFER_OVERFLOW between flushes.
    pub max_record_bytes: usize,
    /// Azure range-download chunk size in bytes.
    pub chunk_bytes: u64,
}

impl Config {
    pub fn defaults(azure: Azure, blob: String, file_type: FileType) -> Self {
        Self {
            azure,
            blob,
            file_type,
            sheet_index: 0,
            shared_strings: libxcsv::SharedStringsMode::Streaming,
            report_every: 10_000,
            max_record_bytes: 16 * 1024 * 1024,
            chunk_bytes: blob_reader::CHUNK_BYTES,
        }
    }
}

/// How the uploaded file should be interpreted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileType {
    Csv,
    Xlsx,
}

impl FileType {
    /// From an explicit client hint (e.g. `?type=xlsx`), else from the file
    /// name's extension. `None` = unrecognizable.
    pub fn detect(explicit: Option<&str>, file_name: Option<&str>) -> Option<Self> {
        let extension = match explicit.map(str::trim).filter(|value| !value.is_empty()) {
            Some(explicit) => Some(explicit),
            None => file_name
                .and_then(|name| name.rsplit_once('.'))
                .map(|(_, extension)| extension),
        }?;

        match extension.to_ascii_lowercase().as_str() {
            "csv" => Some(Self::Csv),
            "xlsx" => Some(Self::Xlsx),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Xlsx => "xlsx",
        }
    }
}

/// The blob path the xlsx conversion output is staged to.
pub fn converted_blob_path(raw: &str) -> String {
    if raw
        .rsplit_once('.')
        .is_some_and(|(_, extension)| extension.eq_ignore_ascii_case("xlsx"))
    {
        format!("{}.csv", &raw[..raw.len() - 5])
    } else {
        format!("{raw}.csv")
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ImportStats {
    pub rows: u64,
    pub bytes_read: u64,
    pub duration: Duration,

    /// Peak resident set size of the whole process, from `/proc/self/status`
    /// (`VmHWM`). The framework's own baseline is part of this; the pipeline
    /// itself stays within a few MiB on top of it.
    pub peak_rss_kib: Option<u64>,
}

/// Messages flowing from the blocking parser to the COPY writer.
enum RecordMessage {
    Record(csv::ByteRecord),
    End,
    Error(String),
}

/// Run one ingest to completion.
///
/// Emits the NDJSON lifecycle on `events`: `started` → `progress`… →
/// `completed`, or `failed` followed by `Err`. The `cancel` sender must stay
/// alive for the run's duration; a change to `true` aborts the COPY.
pub async fn run<W: Write>(
    config: &Config,
    job: Job,
    events: &mut EventWriter<W>,
    cancel: &mut watch::Receiver<bool>,
) -> Result<ImportStats, IngestError> {
    let started_at = Instant::now();

    let blobs = blob::Blobs::from_config(&config.azure).map_err(|error| IngestError::source(error.to_string()))?;
    let source = BlobSource::open(&blobs, &config.blob, config.chunk_bytes)
        .await
        .map_err(|error| IngestError::source(error.to_string()))?;

    events.started(job.entity.as_deref().unwrap_or(""), config.file_type.as_str())?;

    let bytes_read = Arc::new(AtomicU64::new(0));
    let rows = Arc::new(AtomicU64::new(0));

    let (chunk_tx, chunk_rx) = mpsc::channel::<std::io::Result<Bytes>>(CHUNK_CHANNEL_CAPACITY);
    let (record_tx, record_rx) = mpsc::channel::<RecordMessage>(RECORD_CHANNEL_CAPACITY);

    // The source side owns the last chunk sender, so the parser sees the
    // channel close when the input ends or fails.
    let source_task = match config.file_type {
        FileType::Csv => spawn_blob_pump(source, chunk_tx, Arc::clone(&bytes_read)),
        FileType::Xlsx => {
            spawn_conversion(
                config,
                job.delimiter_byte(),
                blobs,
                source,
                chunk_tx,
                Arc::clone(&bytes_read),
            )
            .await?
        }
    };

    // Parser: chunk channel → blocking `csv` reader → bounded record channel.
    let parser_handle = Handle::current();
    let parse_config = CsvParseConfig {
        delimiter: job.delimiter_byte(),
        quote: job.quote_byte(),
        max_record_bytes: config.max_record_bytes,
    };
    let parser = tokio::task::spawn_blocking(move || {
        let reader = ChannelReader::new(parser_handle, chunk_rx);
        let result = csv_reader::parse_csv_stream(reader, &parse_config, |parsed| {
            let record = match parsed {
                csv_reader::ParsedRecord::Header(record) | csv_reader::ParsedRecord::Row(record) => record,
            };
            record_tx.blocking_send(RecordMessage::Record(record)).is_ok()
        });
        let final_message = match result {
            Ok(()) => RecordMessage::End,
            Err(error) => RecordMessage::Error(error.to_string()),
        };
        let _ = record_tx.blocking_send(final_message);
    });

    let outcome = drive(&job, record_rx, events, &bytes_read, &rows, cancel).await;

    // The consumer channels are closed now; the source side and the parser
    // unwind on their own.
    let _ = source_task.await;
    let _ = parser.await;

    match outcome {
        Ok(()) => {
            let stats = ImportStats {
                rows: rows.load(Ordering::Relaxed),
                bytes_read: bytes_read.load(Ordering::Relaxed),
                duration: started_at.elapsed(),
                peak_rss_kib: peak_rss_kib(),
            };
            events.completed(
                stats.rows,
                stats.bytes_read,
                stats.duration.as_millis(),
                stats.peak_rss_kib,
            )?;
            Ok(stats)
        }
        Err(error) => {
            let _ = events.failed(&error.to_string(), rows.load(Ordering::Relaxed));
            Err(error)
        }
    }
}

/// csv: pump the blob through a blocking reader into the chunk channel.
fn spawn_blob_pump(
    source: BlobSource,
    chunk_tx: mpsc::Sender<std::io::Result<Bytes>>,
    bytes_read: Arc<AtomicU64>,
) -> tokio::task::JoinHandle<()> {
    let handle = Handle::current();
    let chunk_bytes = source.chunk_bytes();

    tokio::task::spawn_blocking(move || {
        let mut reader = source.reader(handle);
        let mut buffer = vec![0u8; chunk_bytes as usize];

        loop {
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    bytes_read.fetch_add(read as u64, Ordering::Relaxed);
                    if chunk_tx
                        .blocking_send(Ok(Bytes::copy_from_slice(&buffer[..read])))
                        .is_err()
                    {
                        break; // parser went away — nothing left to feed
                    }
                }
                Err(error) => {
                    let _ = chunk_tx.blocking_send(Err(error));
                    break;
                }
            }
        }
    })
}

/// xlsx: libxcsv converts the (seekable) blob reader on a blocking thread; a
/// tee stages every CSV chunk into a `.csv` blob and feeds the parser.
async fn spawn_conversion(
    config: &Config,
    delimiter: u8,
    blobs: blob::Blobs,
    source: BlobSource,
    chunk_tx: mpsc::Sender<std::io::Result<Bytes>>,
    bytes_read: Arc<AtomicU64>,
) -> Result<tokio::task::JoinHandle<()>, IngestError> {
    let converted_path = converted_blob_path(&config.blob);
    let mut stager = blobs
        .begin(&converted_path, Some("text/csv"))
        .await
        .map_err(|error| IngestError::source(error.to_string()))?;

    let (conversion_tx, mut conversion_rx) = mpsc::channel::<std::io::Result<Vec<u8>>>(CONVERSION_CHANNEL_CAPACITY);

    // Conversion: blocking libxcsv export into the bounded channel.
    let reader_handle = Handle::current();
    let sheet_index = config.sheet_index;
    let shared_strings = config.shared_strings;
    let converter = tokio::task::spawn_blocking(move || {
        let writer = ChannelWriter::new(conversion_tx.clone());
        let result = libxcsv::Workbook::open_with(
            source.reader(reader_handle),
            libxcsv::Options {
                delimiter,
                shared_strings,
                ..Default::default()
            },
        )
        .and_then(|mut workbook| workbook.export_sheet(sheet_index, writer));

        if let Err(error) = result {
            let _ = conversion_tx.blocking_send(Err(std::io::Error::other(error.to_string())));
        }
    });

    // Tee: stage each chunk to Azure and hand it to the parser. The converted
    // blob only commits when the conversion ran to completion (a failed or
    // abandoned conversion leaves uncommitted blocks for the service to GC).
    let tee = tokio::spawn(async move {
        while let Some(message) = conversion_rx.recv().await {
            match message {
                Ok(chunk) => {
                    let bytes = Bytes::from(chunk);
                    bytes_read.fetch_add(bytes.len() as u64, Ordering::Relaxed);

                    if let Err(error) = stager.push(bytes.clone()).await {
                        let _ = chunk_tx.send(Err(std::io::Error::other(error.to_string()))).await;
                        return;
                    }
                    if chunk_tx.send(Ok(bytes)).await.is_err() {
                        return; // parser gone (COPY failed) — conversion aborts on its own
                    }
                }
                Err(error) => {
                    let _ = chunk_tx.send(Err(error)).await;
                    return;
                }
            }
        }

        // A panicked converter never signalled an error; don't commit a
        // possibly partial blob.
        if converter.await.is_err() {
            return;
        }

        if let Err(error) = stager.finish().await {
            tracing::warn!(error = %error, "failed to commit the converted csv blob");
        }
    });

    Ok(tee)
}

/// Consume parsed records: resolve the header mapping, stream every row into
/// COPY, then commit.
async fn drive<W: Write>(
    job: &Job,
    mut record_rx: mpsc::Receiver<RecordMessage>,
    events: &mut EventWriter<W>,
    bytes_read: &AtomicU64,
    rows: &AtomicU64,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), IngestError> {
    // First non-blank record is the header row.
    let header = tokio::select! {
        _ = cancel.changed() => return Err(IngestError::Runtime(super::ingest_error::RuntimeError::Cancelled)),
        message = record_rx.recv() => match message {
            Some(RecordMessage::Record(record)) => record,
            Some(RecordMessage::Error(error)) => return Err(IngestError::csv(error)),
            Some(RecordMessage::End) | None => {
                return Err(IngestError::csv("CSV contains no data rows"));
            }
        },
    };

    let header_index = mapping::HeaderIndex::from_record(&header);
    let resolved = mapping::resolve(job, &header_index)?;

    // Mapping is resolved before touching the database, so a bad job fails
    // before any side effects.
    let mut connection = laravel::db::default_connection_for::<Postgres>()
        .map_err(|error| IngestError::source(format!("database unavailable: {error}")))?
        .acquire()
        .await
        .map_err(|error| IngestError::source(format!("database pool unavailable: {error}")))?;
    let mut transaction = connection.begin().await?;

    let copy_sql = mapping::build_copy_sql(&job.target_table, &resolved.copy_columns);
    let copied = match stream_copy(
        &mut transaction,
        &copy_sql,
        &resolved,
        &mut record_rx,
        events,
        bytes_read,
        rows,
        cancel,
    )
    .await
    {
        Ok(copied) => copied,
        Err(error) => {
            let _ = transaction.rollback().await;
            return Err(error);
        }
    };

    if copied != rows.load(Ordering::Relaxed) {
        let _ = transaction.rollback().await;
        return Err(IngestError::csv(format!(
            "COPY reported {copied} rows but {} records were parsed",
            rows.load(Ordering::Relaxed)
        )));
    }

    transaction.commit().await?;
    Ok(())
}

/// Stream mapped records into `COPY FROM STDIN`.
///
/// Returns the number of rows PostgreSQL reports as copied. On any error the
/// COPY is aborted (server discards the stream) so the caller can roll back.
#[allow(clippy::too_many_arguments)]
async fn stream_copy<W: Write>(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    copy_sql: &str,
    resolved: &mapping::ResolvedMapping,
    record_rx: &mut mpsc::Receiver<RecordMessage>,
    events: &mut EventWriter<W>,
    bytes_read: &AtomicU64,
    rows: &AtomicU64,
    cancel: &mut watch::Receiver<bool>,
) -> Result<u64, IngestError> {
    let mut copy_in = transaction.copy_in_raw(copy_sql).await?;

    let mut row_buffer: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut pending: Vec<u8> = Vec::with_capacity(FLUSH_BYTES);

    let outcome: Result<(), IngestError> = async {
        loop {
            let message = tokio::select! {
                _ = cancel.changed() => {
                    return Err(IngestError::Runtime(super::ingest_error::RuntimeError::Cancelled));
                }
                message = record_rx.recv() => message,
            };
            match message {
                Some(RecordMessage::Record(record)) => {
                    transform::encode_row(&record, resolved, &mut row_buffer);
                    pending.extend_from_slice(&row_buffer);
                    rows.fetch_add(1, Ordering::Relaxed);
                    if pending.len() >= FLUSH_BYTES {
                        copy_in.send(pending.as_slice()).await?;
                        pending.clear();
                    }
                    events.progress(rows.load(Ordering::Relaxed), bytes_read.load(Ordering::Relaxed))?;
                }
                Some(RecordMessage::Error(error)) => return Err(IngestError::csv(error)),
                Some(RecordMessage::End) | None => return Ok(()),
            }
        }
    }
    .await;

    match outcome {
        Ok(()) => {
            if !pending.is_empty() {
                copy_in.send(pending.as_slice()).await?;
            }
            Ok(copy_in.finish().await?)
        }
        Err(error) => {
            // Server discards everything streamed so far; the caller rolls back.
            let _ = copy_in.abort(error.to_string()).await;
            Err(error)
        }
    }
}

/// Peak resident set size in KiB, from `/proc/self/status` (Linux only).
pub fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmHWM:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

/// A `std::io::Write` adapter that fills fixed-size chunks and pushes them
/// through a bounded `tokio::sync::mpsc` channel — the sync→async bridge the
/// conversion thread writes into. Backpressure: when the tee can't keep up,
/// `blocking_send` blocks the conversion.
struct ChannelWriter {
    tx: mpsc::Sender<std::io::Result<Vec<u8>>>,
    chunk: Vec<u8>,
}

impl ChannelWriter {
    fn new(tx: mpsc::Sender<std::io::Result<Vec<u8>>>) -> Self {
        Self {
            tx,
            chunk: Vec::with_capacity(CONVERSION_CHUNK_BYTES),
        }
    }

    fn send_chunk(&mut self) -> std::io::Result<()> {
        let chunk = std::mem::take(&mut self.chunk);
        self.tx
            .blocking_send(Ok(chunk))
            .map_err(|_| std::io::Error::other("tee dropped the conversion (failed or cancelled)"))
    }
}

impl Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut consumed = 0;
        while consumed < buf.len() {
            let take = (CONVERSION_CHUNK_BYTES - self.chunk.len()).min(buf.len() - consumed);
            self.chunk.extend_from_slice(&buf[consumed..consumed + take]);
            consumed += take;
            if self.chunk.len() == CONVERSION_CHUNK_BYTES {
                self.send_chunk()?;
            }
        }
        Ok(consumed)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        // libxcsv flushes the csv writer once at the end of the export; that's
        // when the final partial chunk goes out.
        if !self.chunk.is_empty() {
            self.send_chunk()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only Linux exposes `/proc/self/status`; elsewhere `peak_rss_kib` returns
    /// `None` (the `completed` event just omits `peak_rss_kib`).
    #[test]
    #[cfg(target_os = "linux")]
    fn peak_rss_is_readable_on_linux() {
        let peak = peak_rss_kib().expect("VmHWM present on linux");
        assert!(peak > 0);
    }

    #[test]
    fn peak_rss_kib_is_absent_without_procfs() {
        if !cfg!(target_os = "linux") {
            assert_eq!(peak_rss_kib(), None);
        } else {
            assert!(peak_rss_kib().is_some());
        }
    }

    #[test]
    fn copy_flush_threshold_is_bounded() {
        const { assert!(FLUSH_BYTES <= 1024 * 1024) };
    }

    #[test]
    fn detects_file_types_from_hints_and_extensions() {
        assert_eq!(FileType::detect(Some("xlsx"), Some("a.csv")), Some(FileType::Xlsx));
        assert_eq!(FileType::detect(None, Some("data.XLSX")), Some(FileType::Xlsx));
        assert_eq!(FileType::detect(Some("CSV"), None), Some(FileType::Csv));
        assert_eq!(FileType::detect(None, Some("no-extension")), None);
        assert_eq!(FileType::detect(Some("parquet"), None), None);
        assert_eq!(FileType::detect(None, None), None);
    }

    #[test]
    fn derives_the_converted_blob_path() {
        assert_eq!(converted_blob_path("c/123-report.xlsx"), "c/123-report.csv");
        assert_eq!(converted_blob_path("c/123-report.XLSX"), "c/123-report.csv");
        assert_eq!(converted_blob_path("c/no-extension"), "c/no-extension.csv");
        assert_eq!(converted_blob_path("c/already.csv"), "c/already.csv.csv");
    }
}
