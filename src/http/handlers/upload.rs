use axum::extract::Multipart;
use laravel::config::Section;
use laravel::prelude::*;
use serde::Serialize;

use crate::config::services::Azure;
use crate::services::blob;
use crate::services::pg_copy::FileType;

#[derive(Serialize)]
pub struct Upload {
    pub upload_id: String,
    pub contract_id: String,
    pub blob: String,
    /// How the ingest step will interpret this file.
    pub file_type: &'static str,
    pub bytes: u64,
    pub status: &'static str,
}

#[laravel::query]
pub struct UploadQuery {
    /// Force the file type (`csv` or `xlsx`); defaults to the file name's
    /// extension, falling back to csv.
    #[serde(rename = "type")]
    pub file_type: Option<String>,
}

const FILE_FIELD: &str = "file";

pub async fn store(
    Params(contract_id): Params<String>,
    Query(query): Query<UploadQuery>,
    azure: Section<Azure>,
    mut multipart: Multipart,
) -> laravel::Result<Json<Upload>> {
    let mut upload = None;

    while upload.is_none() {
        let Some(mut field) = multipart
            .next_field()
            .await
            .map_err(|error| laravel::abort_with(400, format!("invalid multipart body: {error}")))?
        else {
            break;
        };

        if field.name() != Some(FILE_FIELD) {
            continue;
        }

        let file_name = field.file_name().unwrap_or("upload");
        let content_type = field.content_type().map(|mime| mime.to_string());
        let Some(file_type) = FileType::detect(query.file_type.as_deref(), Some(file_name)) else {
            laravel::abort!(422, "cannot determine the file type; pass `?type=csv` or `?type=xlsx`");
        };
        let path = blob::blob_path(&contract_id, file_name);

        let mut stager = blob::Blobs::from_config(&azure)?
            .begin(&path, content_type.as_deref())
            .await?;

        while let Some(chunk) = field
            .chunk()
            .await
            .map_err(|error| laravel::abort_with(400, format!("the `file` upload failed to read: {error}")))?
        {
            stager.push(chunk).await?;
        }

        upload = Some((stager.finish().await?, file_type));
    }

    let Some((upload, file_type)) = upload else {
        laravel::abort!(422, "the `file` field is required.");
    };

    Ok(Json(Upload {
        upload_id: uuid::Uuid::new_v4().to_string(),
        contract_id,
        blob: upload.path,
        file_type: file_type.as_str(),
        bytes: upload.bytes,
        status: "processing",
    }))
}
