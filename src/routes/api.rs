use laravel::http::middleware::LimitUploads;
use laravel::prelude::*;
use serde_json::json;

use crate::http::handlers::{chuds, ingest, upload};

pub fn routes(route: &mut Router) {
    route.get("/version", async || Json(json!({ "laravel": laravel::VERSION })));
    route.prefix("/chuds").group(|route| {
        route.get("/", chuds::index);
        route.post("/", chuds::store);
        route.get("/{chud}", chuds::show);
    });

    route.prefix("/upload").group(|route| {
        route
            .post("/{contract_id}", upload::store)
            .middleware(LimitUploads::none());
    });

    route.prefix("/ingest").group(|route| {
        route.post("/", ingest::store);
        route.get("/{ingest_id}", ingest::show);
    });
}
