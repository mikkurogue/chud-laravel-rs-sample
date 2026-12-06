use std::collections::HashSet;

use super::ingest_error::IngestError;
use serde::Deserialize;

/// Hard cap for  the job payload
pub const MAX_JOB_BYTES: usize = 4 * 1024 * 1024;

/// For now omit unit - this isnt "generic and is pure bespoke - figure this out later"
#[derive(Debug, Deserialize)]
pub struct JobColumn {
    pub source: String,
    #[serde(default)]
    pub target: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Job {
    #[serde(default)]
    pub entity: Option<String>,
    #[serde(rename = "tenantId")]
    pub tenant_id: String,
    #[serde(rename = "fileUploadId")]
    pub file_upload_id: String,
    #[serde(rename = "fileId")]
    pub file_id: String,
    #[serde(rename = "targetTable")]
    pub target_table: String,
    #[serde(rename = "entityTargetColumns")]
    pub entity_target_columns: Vec<String>,
    #[serde(default = "default_delimiter")]
    pub delimiter: String,
    #[serde(rename = "quoteStyle")]
    #[serde(default = "default_quote")]
    pub quote_style: String,
    pub columns: Vec<JobColumn>,
}

fn default_quote() -> String {
    String::from("\"")
}

fn default_delimiter() -> String {
    String::from(",")
}

impl Job {
    pub fn parse(bytes: &[u8]) -> Result<Job, IngestError> {
        if bytes.len() > MAX_JOB_BYTES {
            return Err(IngestError::config(format!(
                "Job payload is {} which exceeds the limit of {}",
                bytes.len(),
                MAX_JOB_BYTES
            )));
        }

        let job: Job =
            serde_json::from_slice(bytes).map_err(|e| IngestError::config(format!("Invalid job json: {e}")))?;
        job.validate()?;

        Ok(job)
    }

    /// Parse and validate a job payload from a JSON value.
    pub fn from_value(value: serde_json::Value) -> Result<Job, IngestError> {
        Self::parse(&serde_json::to_vec(&value).map_err(|e| IngestError::config(format!("Invalid job json: {e}")))?)
    }

    /// Validated CSV delimiter byte.
    pub fn delimiter_byte(&self) -> u8 {
        single_byte(&self.delimiter, "delimiter").expect("validated during parse")
    }

    /// Validated CSV quote byte.
    pub fn quote_byte(&self) -> u8 {
        single_byte(&self.quote_style, "quoteStyle").expect("validated during parse")
    }

    fn validate(&self) -> Result<(), IngestError> {
        for (field, value) in [
            ("tenantId", &self.tenant_id),
            ("fileUploadId", &self.file_upload_id),
            ("fileId", &self.file_id),
        ] {
            if value.trim().is_empty() {
                return Err(IngestError::config(format!(
                    "{field} is missing from the configuration"
                )));
            }
        }

        if self.target_table.trim().is_empty() {
            return Err(IngestError::config("Property `targetTable` is undefined or empty"));
        }

        let delimiter = single_byte(&self.delimiter, "delimiter")?;
        let quote = single_byte(&self.quote_style, "quoteStyle")?;
        if delimiter == quote {
            return Err(IngestError::config("fields `delimiter` and `quoteStyle` must differ"));
        }

        if self.columns.is_empty() {
            return Err(IngestError::config("field `columns` can not be empty"));
        }

        let mut seen_targets = HashSet::new();

        for col in &self.columns {
            if col.source.trim().is_empty() {
                return Err(IngestError::config(format!(
                    "Column `{}` must not be empty",
                    col.source
                )));
            }

            // todo add the unit stuff once we figure out what a good way to do this is (ideally
            // units were just their own fuckin thing)

            if col.target.as_deref().map(str::trim).filter(|t| !t.is_empty()).is_none() {
                return Err(IngestError::config(format!(
                    "Column `{}` is missing a target system column",
                    col.source
                )));
            }

            let target = col.target.as_deref().map(str::trim).expect("checked above");
            // if this fails, then the target column is already added to the HashSet
            // we do not want to upsert here - duplicate configuration can be catastrophic for data
            // quality/type/structure on ingestion
            if !seen_targets.insert(target) {
                return Err(IngestError::config(format!(
                    "Target column `{target}` is a duplicate and is already set"
                )));
            }
        }

        Ok(())
    }
}

/// Ensure that the value of a field is exactly 1 ascii byte
fn single_byte(value: &str, field: &str) -> Result<u8, IngestError> {
    let mut chars = value.chars();
    let (Some(single), None) = (chars.next(), chars.next()) else {
        return Err(IngestError::config(format!(
            "{field} must be exactly one character, got {value:?}"
        )));
    };
    let byte = u8::try_from(single as u32)
        .map_err(|_| IngestError::config(format!("`{field}` must be a single ASCII byte")))?;
    if byte == b'\n' || byte == b'\r' {
        return Err(IngestError::config(format!("{field} must not be a newline character")));
    }
    Ok(byte)
}
