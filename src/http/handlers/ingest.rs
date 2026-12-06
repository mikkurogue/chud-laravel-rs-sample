use laravel::config::Section;
use laravel::prelude::*;
use serde_json::json;

use crate::config::services::Azure;
use crate::services::ingest::{self, IngestStatus};
use crate::services::job::Job;
use crate::services::pg_copy::{self, FileType};

#[laravel::input]
pub struct NewIngest {
    /// Blob path of a completed upload (from the upload response).
    pub blob: String,
    /// `csv` or `xlsx`; defaults to the blob name's extension.
    #[serde(rename = "type", default)]
    pub file_type: Option<String>,
    /// Worksheet to convert, xlsx only.
    #[serde(default)]
    pub sheet: Option<usize>,
    /// The ingest job: target table, column mapping, delimiter, quote style.
    pub job: serde_json::Value,
}

/// Queue the ingest of a previously uploaded blob. Returns immediately with
/// the ingest id to poll at `GET /api/ingest/{ingest_id}`.
pub async fn store(azure: Section<Azure>, request: Request) -> laravel::Result<(StatusCode, Json<serde_json::Value>)> {
    let input: NewIngest = request.parse()?;

    let file_name = input.blob.rsplit('/').next().unwrap_or(&input.blob);
    let Some(file_type) = FileType::detect(input.file_type.as_deref(), Some(file_name)) else {
        laravel::abort!(
            422,
            "cannot determine the file type; pass `type: \"csv\"` or `type: \"xlsx\"`"
        );
    };

    let mut job = Job::from_value(input.job)?;
    job.tenant_id = input
        .blob
        .split('/')
        .next()
        .filter(|contract| !contract.is_empty())
        .unwrap_or(&job.tenant_id)
        .to_string();

    let mut config = pg_copy::Config::defaults(Azure::clone(&azure), input.blob, file_type);
    if let Some(sheet) = input.sheet {
        config.sheet_index = sheet;
    }

    let ingest_id = ingest::spawn(config, job)?;

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "ingest_id": ingest_id, "status": "queued" })),
    ))
}

pub async fn show(Params(ingest_id): Params<String>) -> laravel::Result<Json<IngestStatus>> {
    let status = ingest::status(&ingest_id).or_abort(404)?;

    Ok(Json(status))
}
