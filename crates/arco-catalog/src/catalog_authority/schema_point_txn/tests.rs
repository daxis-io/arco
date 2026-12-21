#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "explicit fixture assertions"
)]

use std::collections::BTreeMap;

use super::*;
use crate::catalog_authority::{
    CATALOG_KIND, CatalogRecordV1, MutationResponseV1, SCHEMA_KIND, SchemaRecordV1, create_schema,
    decode_authority_record, encode_json, name_index_key, object_key,
};
use crate::error::CatalogError;

#[derive(Default)]
struct Points {
    rows: BTreeMap<Vec<u8>, Bytes>,
    staged: BTreeMap<Vec<u8>, Bytes>,
    reads: Vec<Vec<u8>>,
    writes: Vec<Vec<u8>>,
    absent: Vec<Vec<u8>>,
    fail_assert: bool,
    fail_absent_io: bool,
    fail_read: Option<usize>,
    fail_write: Option<usize>,
}

impl SchemaPointTxn for Points {
    async fn point_get(&mut self, key: &[u8]) -> Result<Option<VersionedValue>> {
        self.reads.push(key.to_vec());
        if self.fail_read == Some(self.reads.len()) {
            return Err(CatalogError::Storage {
                message: "fixture read failure".into(),
            });
        }
        Ok(self
            .staged
            .get(key)
            .or_else(|| self.rows.get(key))
            .cloned()
            .map(|bytes| VersionedValue::new(bytes, Some(7))))
    }
    async fn point_put(&mut self, key: &[u8], value: Bytes) -> Result<()> {
        self.writes.push(key.to_vec());
        if self.fail_write == Some(self.writes.len()) {
            return Err(CatalogError::Storage {
                message: "fixture stage failure".into(),
            });
        }
        self.staged.insert(key.to_vec(), value);
        Ok(())
    }
    async fn point_assert_absent(&mut self, key: &[u8]) -> Result<()> {
        self.absent.push(key.to_vec());
        if self.fail_absent_io {
            return Err(CatalogError::Storage {
                message: "fixture assertion I/O failure".into(),
            });
        }
        if self.fail_assert || self.rows.contains_key(key) {
            return Err(CatalogError::PreconditionFailed {
                message: "fixture absence conflict".into(),
            });
        }
        Ok(())
    }
}

fn fixture(unrelated: usize) -> Points {
    let parent = CatalogRecordV1 {
        version: 1,
        id: "parent-id".into(),
        name: "parent".into(),
        description: None,
        properties: None,
        storage_root: None,
        created_at: 1,
        updated_at: 1,
        owner_principal_id: None,
    };
    let mut txn = Points::default();
    txn.rows.insert(
        name_index_key(CATALOG_KIND, None, "parent"),
        Bytes::from_static(b"parent-id"),
    );
    txn.rows.insert(
        object_key(CATALOG_KIND, "parent-id"),
        encode_json(&parent, "parent").unwrap(),
    );
    for i in 0..unrelated {
        txn.rows.insert(
            name_index_key(SCHEMA_KIND, Some("parent-id"), &format!("existing-{i}")),
            Bytes::from_static(b"unrelated"),
        );
    }
    txn
}

async fn apply(txn: &mut Points, name: &str, owner: Option<&str>) -> Result<MutationResponseV1> {
    create_schema(
        txn,
        "schema-id",
        "parent",
        name,
        Some("description".into()),
        Some(BTreeMap::from([("property".into(), "value".into())])),
        Some("s3://example/root".into()),
        123,
        owner,
    )
    .await
}

#[tokio::test]
async fn production_schema_interpreter_selects_three_keys_independent_of_catalog_size() {
    for count in [100, 1_000, 100_000] {
        for owner in [None, Some("principal-id")] {
            let mut txn = fixture(count);
            let response = apply(&mut txn, "雪 / schema", owner).await.unwrap();
            let name_key = name_index_key(SCHEMA_KIND, Some("parent-id"), "雪 / schema");
            assert_eq!(
                txn.reads,
                vec![
                    name_index_key(CATALOG_KIND, None, "parent"),
                    object_key(CATALOG_KIND, "parent-id"),
                    name_key.clone()
                ]
            );
            assert_eq!(txn.absent, vec![name_key.clone()]);
            assert_eq!(
                txn.writes,
                vec![object_key(SCHEMA_KIND, "schema-id"), name_key.clone()]
            );
            assert_eq!(txn.staged[&name_key], Bytes::from_static(b"schema-id"));
            let record: SchemaRecordV1 =
                decode_authority_record(&txn.staged[&object_key(SCHEMA_KIND, "schema-id")])
                    .unwrap();
            assert_eq!(record.version, if owner.is_some() { 2 } else { 1 });
            assert_eq!(record.owner_principal_id.as_deref(), owner);
            assert_eq!(record.catalog_id, "parent-id");
            assert_eq!(record.name, "雪 / schema");
            assert_eq!(record.description.as_deref(), Some("description"));
            assert_eq!(record.properties.as_ref().unwrap()["property"], "value");
            assert_eq!(record.storage_root.as_deref(), Some("s3://example/root"));
            assert_eq!((record.created_at, record.updated_at), (123, 123));
            assert_eq!(
                serde_json::to_value(response).unwrap()["value"],
                serde_json::to_value(record).unwrap()
            );
        }
    }
}

#[tokio::test]
async fn production_schema_interpreter_preserves_failure_boundaries() {
    let mut txn = fixture(0);
    assert!(matches!(
        apply(&mut txn, "\n", None).await,
        Err(CatalogError::Validation { .. })
    ));
    assert!(txn.reads.is_empty() && txn.writes.is_empty());
    txn.rows
        .remove(&name_index_key(CATALOG_KIND, None, "parent"));
    assert!(matches!(
        apply(&mut txn, "new", None).await,
        Err(CatalogError::NotFound { .. })
    ));
    assert!(txn.writes.is_empty());

    let mut txn = fixture(0);
    txn.rows.remove(&object_key(CATALOG_KIND, "parent-id"));
    assert!(matches!(
        apply(&mut txn, "new", None).await,
        Err(CatalogError::InvariantViolation { .. })
    ));
    assert!(txn.writes.is_empty());

    let mut txn = fixture(0);
    let key = object_key(CATALOG_KIND, "parent-id");
    let mut corrupt: serde_json::Value = serde_json::from_slice(&txn.rows[&key]).unwrap();
    corrupt["version"] = 999.into();
    txn.rows
        .insert(key, Bytes::from(serde_json::to_vec(&corrupt).unwrap()));
    assert!(apply(&mut txn, "new", None).await.is_err());
    assert!(txn.writes.is_empty());

    let mut txn = fixture(0);
    txn.rows.insert(
        name_index_key(SCHEMA_KIND, Some("parent-id"), "new"),
        Bytes::from_static(b"occupied"),
    );
    assert!(matches!(
        apply(&mut txn, "new", None).await,
        Err(CatalogError::AlreadyExists { .. })
    ));
    assert!(txn.absent.is_empty() && txn.writes.is_empty());

    let mut txn = fixture(0);
    txn.fail_assert = true;
    assert!(matches!(
        apply(&mut txn, "new", None).await,
        Err(CatalogError::PreconditionFailed { .. })
    ));
    assert!(txn.writes.is_empty());
}

#[tokio::test]
async fn production_schema_interpreter_propagates_every_point_io_failure() {
    let mut txn = fixture(0);
    txn.fail_absent_io = true;
    assert!(matches!(
        apply(&mut txn, "new", None).await,
        Err(CatalogError::Storage { .. })
    ));
    assert!(txn.writes.is_empty() && txn.staged.is_empty());
    for read in 1..=3 {
        let mut txn = fixture(0);
        txn.fail_read = Some(read);
        assert!(matches!(
            apply(&mut txn, "new", None).await,
            Err(CatalogError::Storage { .. })
        ));
        assert_eq!(txn.reads.len(), read);
        assert!(txn.writes.is_empty());
    }
    for write in 1..=2 {
        let mut txn = fixture(0);
        txn.fail_write = Some(write);
        assert!(matches!(
            apply(&mut txn, "new", None).await,
            Err(CatalogError::Storage { .. })
        ));
        assert_eq!(txn.writes.len(), write);
        assert!(!txn.rows.contains_key(&object_key(SCHEMA_KIND, "schema-id")));
        assert!(
            !txn.rows
                .contains_key(&name_index_key(SCHEMA_KIND, Some("parent-id"), "new"))
        );
    }
}
