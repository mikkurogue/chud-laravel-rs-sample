use laravel::{model::model, time::Timestamp};

#[model]
pub struct Chud {
    pub id: i64,
    pub name: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

// #[factory(Chud)]
// pub struct ChudFactory;
//
// impl ChudFactory {}
