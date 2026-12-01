use laravel::{
    Result,
    db::{self, col},
    model::create,
    prelude::*,
};
use serde::Deserialize;

use crate::models::Chud;

#[laravel::query]
pub struct ChudFilters {
    pub name: Option<String>,
}

#[derive(Deserialize, laravel::validation::Validate)]
pub struct NewChud {
    pub name: String,
}

pub async fn index(Query(filters): Query<ChudFilters>) -> Result<Json<Vec<Chud>>> {
    let mut query = db::table("chuds").order_by("id");

    if let Some(name) = filters.name.as_deref() {
        query = query.filter(col("name").contains(name));
    }

    Ok(Json(query.get().await?))
}

pub async fn store(Json(input): Json<NewChud>) -> Result<Json<Chud>> {
    let chud = create!(Chud { name: input.name }).await?;

    Ok(Json(chud))
}

pub async fn show(Params(chud_id): Params<i64>) -> Result<Json<Chud>> {
    let chud = db::table("chuds").find::<Chud>(chud_id).await?.or_abort(404)?;

    Ok(Json(chud))
}
