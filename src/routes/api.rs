use laravel::prelude::*;
use serde_json::json;

use crate::http::handlers::chuds;

pub fn routes(route: &mut Router) {
    route.get("/version", async || Json(json!({ "laravel": laravel::VERSION })));
    route.prefix("/chuds").group(|route| {
        route.get("/", chuds::index);
        route.post("/", chuds::store);
        route.get("/{chud}", chuds::show);
    });
}
