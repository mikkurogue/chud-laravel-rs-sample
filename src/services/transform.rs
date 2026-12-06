//! Row transformation: CSV record → encoded PostgreSQL `COPY` text line,
//! ported from `ingestr` (units omitted for now).
//!
//! Encoding mirrors the Node row mapper (`buildRowMapper`):
//! - missing source header → SQL NULL for every row
//! - present-but-empty cell → empty string (not NULL)
//!
//! The COPY line uses text format: fields separated by `\t`, rows by `\n`,
//! `\N` for NULL, and backslash escapes for special bytes.

use super::mapping::ResolvedMapping;

/// Encode one record into a COPY text line (appended to `out`, ends with `\n`).
///
/// `out` is a reusable scratch buffer to keep the hot loop allocation-free
/// apart from unavoidable string growth.
pub fn encode_row(record: &csv::ByteRecord, mapping: &ResolvedMapping, out: &mut Vec<u8>) {
    out.clear();
    let mut first = true;
    for field in &mapping.normal {
        if !first {
            out.push(b'\t');
        }
        first = false;
        match field.source_index.and_then(|source| record.get(source)) {
            Some(value) => escape_field(value, out),
            // Missing header → NULL for the whole column; short row →
            // empty string, matching `row[colIdx] ?? ''` in Node.
            None if field.source_index.is_none() => out.extend_from_slice(b"\\N"),
            None => {}
        }
    }
    out.push(b'\n');
}

/// Escape one field for PostgreSQL COPY text format.
fn escape_field(field: &[u8], out: &mut Vec<u8>) {
    for &byte in field {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            _ => out.push(byte),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::mapping::NormalMapping;

    fn record(fields: &[&str]) -> csv::ByteRecord {
        let mut record = csv::ByteRecord::new();
        for field in fields {
            record.push_field(field.as_bytes());
        }
        record
    }

    fn mapping(targets: &[(Option<usize>, &str)]) -> ResolvedMapping {
        ResolvedMapping {
            normal: targets
                .iter()
                .map(|(source_index, target)| NormalMapping {
                    target: target.to_string(),
                    source_index: *source_index,
                })
                .collect(),
            copy_columns: targets.iter().map(|(_, target)| target.to_string()).collect(),
        }
    }

    fn encode(record: &csv::ByteRecord, mapping: &ResolvedMapping) -> String {
        let mut out = Vec::new();
        encode_row(record, mapping, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn joins_fields_with_tabs_and_ends_with_newline() {
        let mapping = mapping(&[(Some(0), "name"), (Some(1), "age")]);
        assert_eq!(encode(&record(&["Alice", "30"]), &mapping), "Alice\t30\n");
    }

    #[test]
    fn short_rows_encode_empty_strings() {
        let mapping = mapping(&[(Some(0), "name"), (Some(1), "age")]);
        assert_eq!(encode(&record(&["Alice"]), &mapping), "Alice\t\n");
    }

    #[test]
    fn missing_headers_encode_null_for_every_row() {
        let mapping = mapping(&[(None, "nickname")]);
        assert_eq!(encode(&record(&["Alice"]), &mapping), "\\N\n");
    }

    #[test]
    fn empty_cells_stay_empty_strings() {
        let mapping = mapping(&[(Some(0), "name")]);
        assert_eq!(encode(&record(&[""]), &mapping), "\n");
    }

    #[test]
    fn escapes_special_bytes() {
        let mapping = mapping(&[(Some(0), "note")]);
        assert_eq!(
            encode(&record(&["back\\slash\ttab\nnew\rreturn"]), &mapping),
            "back\\\\slash\\ttab\\nnew\\rreturn\n"
        );
    }

    #[test]
    fn preserves_utf8() {
        let mapping = mapping(&[(Some(0), "city")]);
        assert_eq!(encode(&record(&["Jürgen"]), &mapping), "Jürgen\n");
    }
}
