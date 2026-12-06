use super::*;
use arco_core::MemoryBackend;
use futures::future::BoxFuture;
use std::cell::Cell;

tokio::task_local! {
    static AFTER_INDEX_READ: Cell<Option<BoxFuture<'static, ()>>>;
}

// Only the lookup under test yields to the independent writer, exactly once.
pub(super) async fn after_index_read() {
    if let Ok(Some(write)) = AFTER_INDEX_READ.try_with(Cell::take) {
        write.await;
    }
}

#[tokio::test]
async fn by_name_lookup_keeps_name_and_id_across_rename() -> Result<()> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let scope = StateScope::new("tenant", "workspace", "catalog");
    let reader = CatalogAuthority::control_v1(storage.clone(), scope.clone())?;
    let writer = ControlCatalogAuthority::new(storage, scope)?;
    let lookup = |name: &'static str| reader.get_table("default", "sales", name);
    assert!(lookup("old").await?.is_none());
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await?;
    writer
        .create_schema("default", "sales", None, WriteOptions::default())
        .await?;
    let register = |name: &str| {
        writer.register_table_in_schema(
            "default",
            "sales",
            RegisterTableInSchemaRequest {
                name: name.into(),
                description: None,
                location: None,
                format: None,
                table_type: None,
                properties: None,
                columns: vec![],
            },
            WriteOptions::default(),
        )
    };
    let original = register("old").await?;
    let replacement = register("spare").await?;
    assert_ne!(original.id, replacement.id);

    let rename = async move {
        writer
            .rename_table("default", "sales", "old", "new", WriteOptions::default())
            .await
            .expect("rename original");
        writer
            .rename_table("default", "sales", "spare", "old", WriteOptions::default())
            .await
            .expect("reuse old name");
    };
    let in_flight = AFTER_INDEX_READ
        .scope(Cell::new(Some(Box::pin(rename))), lookup("old"))
        .await?;
    let identity = |table: Option<Table>| table.map(|row| (row.name, row.id));
    assert_eq!(
        identity(in_flight),
        Some(("old".into(), original.id.clone()))
    );
    assert_eq!(
        identity(lookup("old").await?),
        Some(("old".into(), replacement.id))
    );
    assert_eq!(
        identity(lookup("new").await?),
        Some(("new".into(), original.id))
    );
    assert!(lookup("spare").await?.is_none());
    Ok(())
}
