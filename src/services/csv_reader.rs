//! Incremental CSV parsing, ported from `ingestr`.
//!
//! The sync `csv` crate does the heavy lifting (quotes, escapes, flexible row
//! widths) on a blocking thread. Async sources bridge into it through
//! [`ChannelReader`]; a bounded channel between the parser and the COPY writer
//! provides end-to-end backpressure.
//!
//! Behaviour parity with the Node parser (`parse-csv-buffer.ts` + `csv-parse`):
//! - UTF-8 BOM stripped from the stream start
//! - configurable delimiter and quote, doubled quote as escape
//! - `flexible` rows: shorter rows yield fewer fields, longer rows keep extras
//! - truly blank lines are skipped (whitespace-only lines are NOT)

use std::io::Read;

/// Internal parser read buffer.
const PARSER_BUFFER_CAPACITY: usize = 256 * 1024;

/// Parser configuration derived from the job payload.
#[derive(Debug, Clone, Copy)]
pub struct CsvParseConfig {
    pub delimiter: u8,
    pub quote: u8,
    /// Abort when a single record exceeds this byte size.
    pub max_record_bytes: usize,
}

/// One parsed record. The first non-blank record is the header.
#[derive(Debug)]
pub enum ParsedRecord {
    Header(csv::ByteRecord),
    Row(csv::ByteRecord),
}

/// CSV parse failure: either the `csv` crate errored or a policy limit hit.
#[derive(Debug)]
pub enum CsvParseError {
    Parse(csv::Error),
    Message(String),
}

impl std::fmt::Display for CsvParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CsvParseError::Parse(error) => write!(f, "{error}"),
            CsvParseError::Message(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for CsvParseError {}

impl From<csv::Error> for CsvParseError {
    fn from(error: csv::Error) -> Self {
        CsvParseError::Parse(error)
    }
}

/// Parse a CSV stream record by record.
///
/// `on_record` returns `false` to stop (consumer gone or cancelled); parsing
/// then ends cleanly with `Ok(())`.
pub fn parse_csv_stream<R, F>(reader: R, config: &CsvParseConfig, mut on_record: F) -> Result<(), CsvParseError>
where
    R: Read,
    F: FnMut(ParsedRecord) -> bool,
{
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(config.delimiter)
        .quote(config.quote)
        // csv-parse never treats backslash as an escape; doubled quotes only.
        .escape(None)
        .double_quote(true)
        .flexible(true)
        .has_headers(false)
        .buffer_capacity(PARSER_BUFFER_CAPACITY)
        .from_reader(BomReader::new(reader));

    let mut is_header = true;
    let mut record = csv::ByteRecord::new();
    loop {
        match reader.read_byte_record(&mut record) {
            Ok(false) => return Ok(()),
            Ok(true) => {
                if is_blank_record(&record) {
                    continue;
                }
                if record_size(&record) > config.max_record_bytes {
                    return Err(CsvParseError::Message(format!(
                        "csv record of {} bytes exceeds the maximum record size of {} bytes",
                        record_size(&record),
                        config.max_record_bytes
                    )));
                }
                let parsed = if is_header {
                    is_header = false;
                    ParsedRecord::Header(record.clone())
                } else {
                    ParsedRecord::Row(record.clone())
                };
                if !on_record(parsed) {
                    return Ok(());
                }
            }
            Err(error) => return Err(CsvParseError::Parse(error)),
        }
    }
}

/// A record representing a blank line: either no fields, or a single empty
/// unquoted field.
fn is_blank_record(record: &csv::ByteRecord) -> bool {
    match record.len() {
        0 => true,
        1 => record.get(0).is_some_and(<[u8]>::is_empty),
        _ => false,
    }
}

/// Approximate raw record size (field bytes + separators), used to guard
/// against a single pathological row ballooning memory.
fn record_size(record: &csv::ByteRecord) -> usize {
    let fields = record.len();
    record.iter().map(|field| field.len()).sum::<usize>() + fields.saturating_sub(1)
}

/// Bridges an async byte stream (Azure blob or an xlsx conversion) into the
/// blocking CSV parser. Chunks arrive through a bounded channel, so a slow
/// parser slows the source read.
pub struct ChannelReader {
    handle: tokio::runtime::Handle,
    rx: tokio::sync::mpsc::Receiver<std::io::Result<bytes::Bytes>>,
    current: bytes::Bytes,
    position: usize,
}

impl ChannelReader {
    pub fn new(handle: tokio::runtime::Handle, rx: tokio::sync::mpsc::Receiver<std::io::Result<bytes::Bytes>>) -> Self {
        Self {
            handle,
            rx,
            current: bytes::Bytes::new(),
            position: 0,
        }
    }
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if self.position < self.current.len() {
                let count = (self.current.len() - self.position).min(buf.len());
                buf[..count].copy_from_slice(&self.current[self.position..self.position + count]);
                self.position += count;
                return Ok(count);
            }
            // Block the parsing thread on the async channel; the runtime keeps
            // making progress elsewhere.
            match self.handle.block_on(self.rx.recv()) {
                Some(Ok(chunk)) => {
                    self.current = chunk;
                    self.position = 0;
                }
                Some(Err(error)) => return Err(std::io::Error::other(error.to_string())),
                None => return Ok(0),
            }
        }
    }
}

/// Strips a UTF-8 BOM from the start of a stream, whatever the chunking.
pub struct BomReader<R> {
    inner: R,
    prefix: std::io::Cursor<Vec<u8>>,
    checked: bool,
}

impl<R> BomReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            prefix: std::io::Cursor::new(Vec::new()),
            checked: false,
        }
    }
}

impl<R: Read> Read for BomReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !self.checked {
            self.checked = true;
            let mut head = [0u8; 3];
            let mut filled = 0;
            while filled < head.len() {
                let read = self.inner.read(&mut head[filled..])?;
                if read == 0 {
                    break;
                }
                filled += read;
            }
            if filled == head.len() && head == [0xEF, 0xBB, 0xBF] {
                // BOM consumed — serve nothing from the prefix.
            } else {
                self.prefix = std::io::Cursor::new(head[..filled].to_vec());
            }
        }
        if (self.prefix.position() as usize) < self.prefix.get_ref().len() {
            let read = self.prefix.read(buf)?;
            if read > 0 {
                return Ok(read);
            }
        }
        self.inner.read(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_all(input: &[u8], delimiter: u8, quote: u8) -> Vec<Vec<String>> {
        let mut records = Vec::new();
        parse_csv_stream(
            std::io::Cursor::new(input),
            &CsvParseConfig {
                delimiter,
                quote,
                max_record_bytes: 1024 * 1024,
            },
            |record| {
                let fields = match &record {
                    ParsedRecord::Header(record) | ParsedRecord::Row(record) => record
                        .iter()
                        .map(|field| String::from_utf8_lossy(field).to_string())
                        .collect::<Vec<_>>(),
                };
                records.push(fields);
                true
            },
        )
        .expect("parse succeeds");
        records
    }

    fn to_fields(parsed: &ParsedRecord) -> Vec<String> {
        match parsed {
            ParsedRecord::Header(record) | ParsedRecord::Row(record) => record
                .iter()
                .map(|field| String::from_utf8_lossy(field).to_string())
                .collect(),
        }
    }

    #[test]
    fn parses_simple_csv_with_headers_and_rows() {
        let records = parse_all(b"name,age\nAlice,30\nBob,25\n", b',', b'"');
        assert_eq!(records.len(), 3);
        assert_eq!(records[0], vec!["name", "age"]);
        assert_eq!(records[1], vec!["Alice", "30"]);
        assert_eq!(records[2], vec!["Bob", "25"]);
    }

    #[test]
    fn strips_utf8_bom() {
        let mut input = vec![0xEF, 0xBB, 0xBF];
        input.extend_from_slice(b"name,age\nAlice,30\n");
        let records = parse_all(&input, b',', b'"');
        assert_eq!(records[0], vec!["name", "age"]);
        assert_eq!(records[1], vec!["Alice", "30"]);
    }

    #[test]
    fn strips_utf8_bom_split_across_chunks() {
        struct TinyChunks<'a> {
            data: &'a [u8],
            offset: usize,
        }
        impl Read for TinyChunks<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.offset >= self.data.len() || buf.is_empty() {
                    return Ok(0);
                }
                // One byte at a time to force BOM bytes into separate reads.
                buf[0] = self.data[self.offset];
                self.offset += 1;
                Ok(1)
            }
        }
        let mut input = vec![0xEF, 0xBB, 0xBF];
        input.extend_from_slice(b"name\nAlice\n");
        let mut records = Vec::new();
        parse_csv_stream(
            TinyChunks {
                data: &input,
                offset: 0,
            },
            &CsvParseConfig {
                delimiter: b',',
                quote: b'"',
                max_record_bytes: 1024,
            },
            |record| {
                records.push(to_fields(&record));
                true
            },
        )
        .unwrap();
        assert_eq!(records[0], vec!["name"]);
        assert_eq!(records[1], vec!["Alice"]);
    }

    #[test]
    fn empty_input_yields_no_records() {
        assert!(parse_all(b"", b',', b'"').is_empty());
    }

    #[test]
    fn header_only_input_yields_one_record() {
        let records = parse_all(b"name,age\n", b',', b'"');
        assert_eq!(records.len(), 1);
        assert_eq!(records[0], vec!["name", "age"]);
    }

    #[test]
    fn preserves_utf8_characters() {
        let records = parse_all("city,name\nAmsterdam,Jürgen\n".as_bytes(), b',', b'"');
        assert_eq!(records[1], vec!["Amsterdam", "Jürgen"]);
    }

    #[test]
    fn handles_quoted_fields_with_commas() {
        let records = parse_all(b"name,address\nAlice,\"123 Main St, Apt 4\"\n", b',', b'"');
        assert_eq!(records[1], vec!["Alice", "123 Main St, Apt 4"]);
    }

    #[test]
    fn handles_escaped_quotes_within_quoted_fields() {
        let records = parse_all(b"name,note\nAlice,\"She said \"\"hello\"\"\"\n", b',', b'"');
        assert_eq!(records[1], vec!["Alice", "She said \"hello\""]);
    }

    #[test]
    fn handles_multi_line_fields_in_quotes() {
        let records = parse_all(b"name,note\nAlice,\"line1\nline2\"\n", b',', b'"');
        assert_eq!(records[1], vec!["Alice", "line1\nline2"]);
    }

    #[test]
    fn supports_semicolon_delimiter() {
        let records = parse_all(b"consignment_id;date;origin_city\n37642;2025-02-26;Venlo\n", b';', b'"');
        assert_eq!(records[0], vec!["consignment_id", "date", "origin_city"]);
        assert_eq!(records[1], vec!["37642", "2025-02-26", "Venlo"]);
    }

    #[test]
    fn honors_single_quote_qualifier() {
        let records = parse_all(
            b"order_number,origin,mass_kg\nORD-001,'Rotterdam, NL',1250.5\n",
            b',',
            b'\'',
        );
        assert_eq!(records[1], vec!["ORD-001", "Rotterdam, NL", "1250.5"]);
    }

    #[test]
    fn double_quotes_are_literal_when_qualifier_is_single_quote() {
        let records = parse_all(b"name,note\nAlice,'say \"hi\"'\n", b',', b'\'');
        assert_eq!(records[1], vec!["Alice", "say \"hi\""]);
    }

    #[test]
    fn keeps_whitespace_only_values() {
        let records = parse_all(b"name,age\n   , \n", b',', b'"');
        assert_eq!(records[1], vec!["   ", " "]);
    }

    #[test]
    fn relaxed_short_rows_have_fewer_fields() {
        let records = parse_all(b"a,b,c\n1\n", b',', b'"');
        assert_eq!(records[1], vec!["1"]);
    }

    #[test]
    fn relaxed_long_rows_keep_extra_fields() {
        let records = parse_all(b"a,b\n1,2,3,4\n", b',', b'"');
        assert_eq!(records[1], vec!["1", "2", "3", "4"]);
    }

    #[test]
    fn skips_blank_lines() {
        let records = parse_all(b"a,b\n\n1,2\n\n3,4\n", b',', b'"');
        assert_eq!(records.len(), 3);
        assert_eq!(records[0], vec!["a", "b"]);
        assert_eq!(records[1], vec!["1", "2"]);
        assert_eq!(records[2], vec!["3", "4"]);
    }

    #[test]
    fn handles_crlf_line_endings() {
        let records = parse_all(b"name,age\r\nAlice,30\r\n", b',', b'"');
        assert_eq!(records[1], vec!["Alice", "30"]);
    }

    #[test]
    fn trailing_newline_does_not_produce_a_phantom_row() {
        let records = parse_all(b"a,b\n1,2\n", b',', b'"');
        assert_eq!(records.len(), 2);
    }

    #[test]
    fn stops_when_consumer_returns_false() {
        let mut count = 0;
        parse_csv_stream(
            std::io::Cursor::new(b"a,b\n1,2\n3,4\n".as_slice()),
            &CsvParseConfig {
                delimiter: b',',
                quote: b'"',
                max_record_bytes: 1024,
            },
            |_record| {
                count += 1;
                count < 2
            },
        )
        .unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn rejects_records_over_the_size_limit() {
        let error = parse_csv_stream(
            std::io::Cursor::new(b"a\nhello-world\n".as_slice()),
            &CsvParseConfig {
                delimiter: b',',
                quote: b'"',
                max_record_bytes: 4,
            },
            |_| true,
        )
        .expect_err("record exceeds limit");
        assert!(error.to_string().contains("maximum record size"));
    }

    #[test]
    fn channel_reader_yields_chunked_bytes() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        handle.block_on(async move {
            tx.send(Ok(bytes::Bytes::from_static(b"hello "))).await.unwrap();
            tx.send(Ok(bytes::Bytes::from_static(b"world"))).await.unwrap();
            drop(tx);
        });

        let mut reader = ChannelReader::new(handle, rx);
        let mut output = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut output).unwrap();
        assert_eq!(output, b"hello world");
    }

    #[test]
    fn channel_reader_surfaces_source_errors() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        handle.block_on(async move {
            tx.send(Err(std::io::Error::other("blob download failed")))
                .await
                .unwrap();
        });

        let mut reader = ChannelReader::new(handle, rx);
        let mut buffer = [0u8; 16];
        let error = std::io::Read::read(&mut reader, &mut buffer).expect_err("source error");
        assert!(error.to_string().contains("blob download failed"));
    }
}
