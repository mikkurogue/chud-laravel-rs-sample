//! Column mapping: header resolution and the COPY column list, ported from
//! `ingestr` (units omitted for now).
//!
//! Purely configuration-driven — the job carries the target table and the
//! mapped columns. A wrong target column is rejected by Postgres at COPY time
//! (the transaction rolls back).

use std::collections::HashMap;

use super::ingest_error::IngestError;
use super::job::Job;

/// Header name → column index, built from the first CSV record.
///
/// Headers are Unicode-trimmed; empty headers are dropped. Duplicate header
/// names resolve to the **last** occurrence, matching the Node parser
/// (`parse-csv-buffer.ts` builds row objects in index order, so later columns
/// overwrite earlier ones).
pub struct HeaderIndex {
    map: HashMap<String, usize>,
}

impl HeaderIndex {
    pub fn from_record(record: &csv::ByteRecord) -> Self {
        let mut map = HashMap::new();
        for (index, field) in record.iter().enumerate() {
            let name = String::from_utf8_lossy(field).trim().to_string();
            if !name.is_empty() {
                map.insert(name, index);
            }
        }
        Self { map }
    }

    pub fn index_of(&self, header: &str) -> Option<usize> {
        self.map.get(header).copied()
    }
}

/// A mapped target column and the resolved source index (`None` = header
/// absent from the file → every row gets SQL NULL).
#[derive(Debug)]
pub struct NormalMapping {
    pub target: String,
    pub source_index: Option<usize>,
}

/// Fully resolved mapping for one import.
#[derive(Debug)]
pub struct ResolvedMapping {
    pub normal: Vec<NormalMapping>,
    /// Column list for the COPY statement, aligned with `normal`.
    pub copy_columns: Vec<String>,
}

/// Resolve job columns against the file's header row.
pub fn resolve(job: &Job, header: &HeaderIndex) -> Result<ResolvedMapping, IngestError> {
    let normal: Vec<NormalMapping> = job
        .columns
        .iter()
        .map(|column| {
            // Job validation guarantees a non-empty target.
            let target = column
                .target
                .as_deref()
                .map(str::trim)
                .expect("validated during job parse")
                .to_string();
            NormalMapping {
                target,
                source_index: header.index_of(column.source.trim()),
            }
        })
        .collect();

    let copy_columns = normal.iter().map(|mapping| mapping.target.clone()).collect();

    Ok(ResolvedMapping { normal, copy_columns })
}

/// Build the `COPY … FROM STDIN` statement for the resolved column list.
///
/// Targets come from the job configuration, so identifier quoting is
/// belt-and-braces.
pub fn build_copy_sql(table: &str, columns: &[String]) -> String {
    let columns = columns
        .iter()
        .map(|column| format!("\"{column}\""))
        .collect::<Vec<_>>()
        .join(", ");
    format!("COPY {table} ({columns}) FROM STDIN WITH (FORMAT text)")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(fields: &[&str]) -> HeaderIndex {
        let mut record = csv::ByteRecord::new();
        for field in fields {
            record.push_field(field.as_bytes());
        }
        HeaderIndex::from_record(&record)
    }

    fn make_job(columns_json: &str) -> Job {
        let json = format!(
            r#"{{
                "tenantId": "t",
                "fileUploadId": "u",
                "fileId": "f",
                "targetTable": "chuds",
                "entityTargetColumns": ["name"],
                "columns": {columns_json}
            }}"#
        );
        Job::parse(json.as_bytes()).expect("job parses")
    }

    #[test]
    fn trims_headers_and_drops_empty_ones() {
        let index = header(&["  name ", "", "age"]);
        assert_eq!(index.index_of("name"), Some(0));
        assert_eq!(index.index_of("age"), Some(2));
        assert_eq!(index.index_of(""), None);
        assert_eq!(index.index_of("missing"), None);
    }

    #[test]
    fn duplicate_headers_resolve_to_the_last_occurrence() {
        let index = header(&["a", "b", "a"]);
        assert_eq!(index.index_of("a"), Some(2));
    }

    #[test]
    fn resolves_missing_source_headers_to_null() {
        let job = make_job(
            r#"[
                {"source": "Name", "target": "name"},
                {"source": "Not In File", "target": "nickname"}
            ]"#,
        );
        let mapping = resolve(&job, &header(&["Name", "Other"])).unwrap();

        assert_eq!(mapping.normal.len(), 2);
        assert_eq!(mapping.normal[0].source_index, Some(0));
        assert_eq!(mapping.normal[1].source_index, None);
        assert_eq!(mapping.copy_columns, vec!["name", "nickname"]);
    }

    #[test]
    fn builds_the_copy_statement() {
        let sql = build_copy_sql("chuds", &["name".to_string(), "age".to_string()]);
        assert_eq!(sql, "COPY chuds (\"name\", \"age\") FROM STDIN WITH (FORMAT text)");
    }
}
