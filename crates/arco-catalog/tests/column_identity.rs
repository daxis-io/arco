//! Catalog identity is independent of names, positions and file-format IDs.

use arco_catalog::Column;
use arco_catalog::column_identity::{CatalogColumns, ColumnIdentity};

fn column(id: &str, name: &str, ordinal: i32) -> Column {
    Column {
        id: id.into(),
        table_id: "jobs".into(),
        name: name.into(),
        data_type: "long".into(),
        is_nullable: false,
        ordinal,
        description: None,
    }
}

#[test]
fn lookup_survives_rename_and_reorder_but_never_reuses_a_name() -> arco_catalog::Result<()> {
    let old = column("c1", "revenue", 0);
    let records = [column("c1", "gross", 1), column("c2", "revenue", 0)];
    let columns = CatalogColumns::new("jobs", &records)?;
    assert_eq!(
        columns.get(old.identity()).map(|c| c.name.as_str()),
        Some("gross")
    );
    assert_eq!(
        columns.by_ordinal().first().map(|c| c.id.as_str()),
        Some("c2")
    );
    assert!(
        columns
            .get(ColumnIdentity {
                table_id: "other",
                column_id: "c1"
            })
            .is_none()
    );
    let replacement = [column("c2", "revenue", 0)];
    assert!(
        CatalogColumns::new("jobs", &replacement)?
            .get(old.identity())
            .is_none()
    );
    Ok(())
}

#[test]
fn refuses_broken_catalog_sets() {
    let original = column("c1", "revenue", 0);
    for other in [
        column("", "cost", 1),
        column("c1", "cost", 1),
        column("c2", "revenue", 1),
        column("c2", "cost", 0),
        column("c2", "cost", 2),
        column("c2", "cost", -1),
        Column {
            table_id: "other".into(),
            ..column("c2", "cost", 1)
        },
    ] {
        assert!(CatalogColumns::new("jobs", &[original.clone(), other]).is_err());
    }
    assert!(CatalogColumns::new("", &[]).is_err());
    assert!(CatalogColumns::new("jobs", &[]).is_ok());
}
