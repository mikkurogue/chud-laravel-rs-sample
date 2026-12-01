use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("chuds", |table| {
            table.id();
            table.timestamps();
        })
        .await
}
