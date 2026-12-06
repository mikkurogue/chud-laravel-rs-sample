use laravel::http::client::Attachment;
use laravel::testing::prelude::*;
use serde_json::{Value, json};

use app::config::services::Azure;
use app::services::blob;

fn job() -> Value {
    json!({
        "tenantId": "tenant-1",
        "fileUploadId": "upload-1",
        "fileId": "file-1",
        "targetTable": "chuds",
        "entityTargetColumns": ["name"],
        "columns": [{ "source": "name", "target": "name" }]
    })
}

const NAMES: &[&str] = &["Alice", "Comma, Name", "Jürgen", "Quote\"Inside"];

async fn ingest_and_wait(app: &Application, blob: &str, file_type: Option<&str>) -> Value {
    let mut request = json!({ "blob": blob, "job": job() });
    if let Some(file_type) = file_type {
        request["type"] = json!(file_type);
    }

    let response = app.post("/api/ingest").json(request).await;
    response.assert_status(202);

    let ingest_id = response.json()["ingest_id"].as_str().expect("ingest id").to_string();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let status = app.get(format!("/api/ingest/{ingest_id}")).await.json();
        match status["status"].as_str() {
            Some("completed") | Some("failed") => return status,
            _ => {}
        }
        assert!(
            std::time::Instant::now() < deadline,
            "ingest did not finish in time: {status}"
        );
        laravel::task::sleep(std::time::Duration::from_millis(100)).await;
    }
}

async fn assert_blob_exists(app: &Application, path: &str) {
    let azure = app.config().section::<Azure>();
    let blobs = blob::Blobs::from_config(azure).expect("blob client");
    assert!(
        blobs.blob_exists(path).await.unwrap_or(false),
        "blob {path} should exist"
    );
}

#[laravel::test]
async fn a_csv_upload_streams_to_azure_and_copies_into_chuds(app: Application) {
    let csv = "name,qty\nAlice,30\n\"Comma, Name\",9\nJürgen,42\n\"Quote\"\"Inside\",7\n";
    let upload = app
        .post("/api/upload/contract-42")
        .attach("file", Attachment::from_data(csv.as_bytes(), "chuds.csv"))
        .await
        .assert_ok()
        .json();

    assert_eq!(upload["file_type"], "csv");
    let blob_path = upload["blob"].as_str().expect("blob path").to_string();
    assert!(blob_path.starts_with("contract-42/"));

    let status = ingest_and_wait(&app, &blob_path, None).await;
    assert_eq!(status["status"], "completed", "events: {}", status["events"]);
    assert_eq!(status["rows"], 4);
    assert!(status["bytes_read"].as_u64().is_some_and(|bytes| bytes > 0));
    assert!(status["peak_rss_kib"].as_u64().is_some_and(|rss| rss > 0));

    for name in NAMES {
        app.assert_database_has("chuds", json!({ "name": name })).await;
    }
    app.assert_database_missing("chuds", json!({ "name": "name" })).await;
    app.assert_database_missing("chuds", json!({ "name": "qty" })).await;
}

#[laravel::test]
async fn an_xlsx_upload_converts_to_csv_and_copies_into_chuds(app: Application) {
    let upload = app
        .post("/api/upload/contract-42")
        .attach("file", Attachment::from_path("tests/fixtures/chuds.xlsx"))
        .await
        .assert_ok()
        .json();

    assert_eq!(upload["file_type"], "xlsx");
    let blob_path = upload["blob"].as_str().expect("blob path").to_string();

    let status = ingest_and_wait(&app, &blob_path, None).await;
    assert_eq!(status["status"], "completed", "events: {}", status["events"]);
    assert_eq!(status["rows"], 4);
    assert!(status["bytes_read"].as_u64().is_some_and(|bytes| bytes > 0));

    for name in NAMES {
        app.assert_database_has("chuds", json!({ "name": name })).await;
    }

    // The conversion output is teed into its own csv blob next to the workbook.
    let converted = blob_path.replace(".xlsx", ".csv");
    assert!(converted.ends_with(".csv") && converted != blob_path);
    assert_blob_exists(&app, &converted).await;
}

#[laravel::test]
async fn an_explicit_type_query_param_overrides_the_extension(app: Application) {
    let upload = app
        .post("/api/upload/contract-42?type=xlsx")
        .attach(
            "file",
            Attachment::from_data(b"not really xlsx".as_slice(), "chuds.csv"),
        )
        .await
        .assert_ok()
        .json();

    assert_eq!(upload["file_type"], "xlsx");
}

#[laravel::test]
async fn an_ingest_of_a_blob_with_an_unknown_type_is_rejected(app: Application) {
    let response = app
        .post("/api/ingest")
        .json(json!({ "blob": "contract-42/thing.parquet", "job": job() }))
        .await;

    response.assert_status(422);
}

#[laravel::test]
async fn an_ingest_with_a_broken_job_fails_without_copying(app: Application) {
    let csv = "name,qty\nAlice,30\n";
    let upload = app
        .post("/api/upload/contract-42")
        .attach("file", Attachment::from_data(csv.as_bytes(), "chuds.csv"))
        .await
        .assert_ok()
        .json();

    let bad_job = json!({
        "tenantId": "tenant-1",
        "fileUploadId": "upload-1",
        "fileId": "file-1",
        "targetTable": "chuds",
        "entityTargetColumns": ["name"],
        "columns": [{ "source": "qty", "target": "does_not_exist" }]
    });

    let mut request = json!({ "blob": upload["blob"], "job": bad_job });
    request["type"] = json!("csv");

    let response = app.post("/api/ingest").json(request).await;
    response.assert_status(202);
    let ingest_id = response.json()["ingest_id"].as_str().expect("ingest id").to_string();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let status = loop {
        let status = app.get(format!("/api/ingest/{ingest_id}")).await.json();
        match status["status"].as_str() {
            Some("completed") | Some("failed") => break status,
            _ => {}
        }
        assert!(
            std::time::Instant::now() < deadline,
            "ingest did not finish in time: {status}"
        );
        laravel::task::sleep(std::time::Duration::from_millis(100)).await;
    };

    assert_eq!(status["status"], "failed", "events: {}", status["events"]);
    app.assert_database_missing("chuds", json!({ "name": "Alice" })).await;
}

#[laravel::test]
async fn an_unknown_ingest_id_reports_not_found(app: Application) {
    app.get("/api/ingest/nope").await.assert_status(404);
}
