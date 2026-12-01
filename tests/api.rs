use laravel::testing::prelude::*;
use serde_json::json;

#[laravel::test]
async fn the_api_reports_laravels_version(app: Application) {
    app.get("/api/version")
        .await
        .assert_ok()
        .assert_json(json!({ "laravel": laravel::VERSION }));
}

#[laravel::test]
async fn a_chud_is_created_and_stored(app: Application) {
    app.post("/api/chuds")
        .json(json!({ "name": "Mikku" }))
        .await
        .assert_ok()
        .assert_json(json!({ "name": "Mikku" }));

    app.assert_database_has("chuds", json!({ "name": "Mikku" })).await;
}

#[laravel::test]
async fn chuds_are_listed(app: Application) {
    for name in ["Mikku", "Taylor"] {
        app.post("/api/chuds").json(json!({ "name": name })).await.assert_ok();
    }

    app.get("/api/chuds")
        .await
        .assert_ok()
        .assert_json(json!([{ "name": "Mikku" }, { "name": "Taylor" }]));
}

#[laravel::test]
async fn chuds_can_be_filtered_by_name(app: Application) {
    for name in ["Chud Mikku", "Taylor", "Another Chud"] {
        app.post("/api/chuds").json(json!({ "name": name })).await.assert_ok();
    }

    app.get("/api/chuds?name=chud")
        .await
        .assert_ok()
        .assert_json(json!([{ "name": "Chud Mikku" }, { "name": "Another Chud" }]));
}

#[laravel::test]
async fn a_single_chud_is_shown(app: Application) {
    let response = app.post("/api/chuds").json(json!({ "name": "Mikku" })).await;
    response.assert_ok();

    let id = response.json()["id"].as_i64().expect("the chud has an id");

    app.get(&format!("/api/chuds/{id}"))
        .await
        .assert_ok()
        .assert_json(json!({ "id": id, "name": "Mikku" }));
}

#[laravel::test]
async fn a_missing_chud_is_not_found(app: Application) {
    app.get("/api/chuds/999").await.assert_not_found();
}
