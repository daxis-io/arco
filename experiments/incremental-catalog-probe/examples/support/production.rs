//! Qualification-only production interpreter bridge, shared by memory and HTTP actors.
use arco_catalog::catalog_authority::schema_point_txn::{SchemaCreateFixture, SchemaPointTxn};
use arco_catalog::{CatalogError, state_store::VersionedValue};
use arco_incremental_catalog_probe::{Authority, Error, PointTxn};
use bytes::Bytes;
use std::collections::BTreeMap;

pub(crate) fn key(bytes: &[u8]) -> String {
    format!("kv/{}", hex::encode(bytes))
}
pub(crate) fn rows(rows: &BTreeMap<Vec<u8>, Bytes>) -> BTreeMap<String, Vec<u8>> {
    rows.iter().map(|(k, v)| (key(k), v.to_vec())).collect()
}
fn storage_error(error: Error) -> CatalogError {
    match error {
        Error::Backpressure("point value bound") => CatalogError::UnsupportedAuthorityFormat {
            message: "encoded record exceeds the indexed experiment eligibility limit".into(),
        },
        error => CatalogError::Storage {
            message: error.to_string(),
        },
    }
}
pub(crate) struct Indexed {
    pub(crate) txn: PointTxn,
    pub(crate) reads: Vec<Vec<u8>>,
    pub(crate) writes: Vec<(Vec<u8>, Bytes)>,
}
impl Indexed {
    pub(crate) async fn open(authority: &Authority) -> Result<Self, Error> {
        Ok(Self {
            txn: authority.begin_points().await?,
            reads: Vec::new(),
            writes: Vec::new(),
        })
    }
}
impl SchemaPointTxn for Indexed {
    async fn point_get(&mut self, k: &[u8]) -> arco_catalog::Result<Option<VersionedValue>> {
        self.reads.push(k.to_vec());
        Ok(self
            .txn
            .get(&key(k))
            .await
            .map_err(storage_error)?
            .map(|(bytes, generation)| VersionedValue::new(Bytes::from(bytes), generation)))
    }
    async fn point_put(&mut self, k: &[u8], value: Bytes) -> arco_catalog::Result<()> {
        self.txn
            .put(&key(k), value.to_vec())
            .await
            .map_err(storage_error)?;
        self.writes.push((k.to_vec(), value));
        Ok(())
    }
    async fn point_delete(&mut self, k: &[u8]) -> arco_catalog::Result<()> {
        self.txn.delete(&key(k)).await.map_err(storage_error)
    }
    async fn point_assert_absent(&mut self, k: &[u8]) -> arco_catalog::Result<()> {
        self.txn.assert_absent(&key(k)).await.map_err(|e| match e {
            Error::Invalid("point absence precondition") => CatalogError::PreconditionFailed {
                message: "indexed absence conflict".into(),
            },
            e => storage_error(e),
        })
    }
}
pub(crate) fn command<'a>(name: &'a str, owner: Option<&'a str>) -> SchemaCreateFixture<'a> {
    SchemaCreateFixture {
        id: "schema-fixed-id",
        catalog: "parent",
        name,
        description: Some("real production codec".into()),
        properties: Some(BTreeMap::from([("key".into(), "value".into())])),
        storage_root: Some("s3://example/root".into()),
        occurred_at_ms: 123,
        owner,
    }
}
