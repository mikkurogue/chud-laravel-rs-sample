use laravel::{Result, db, model::create, prelude::*};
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
    let chuds = Chud::query()
        .when_some(filters.name, |query, name| query.filter(Chud::name.contains(name)))
        .get()
        .await?;

    Ok(Json(chuds))
}

pub async fn store(Json(input): Json<NewChud>) -> Result<Json<Chud>> {
    let chud = create!(Chud { name: input.name }).await?;

    Ok(Json(chud))
}

pub async fn show(Params(chud_id): Params<i64>) -> Result<Json<Chud>> {
    let chud = Chud::query().find(chud_id).await?.or_abort(404)?;

    Ok(Json(chud))
}
