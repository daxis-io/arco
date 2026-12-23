//! Offline commands that change the permission ledger of an indexed metastore.
//!
//! An entry has no effect there until HEAD covers it, so such a command
//! publishes the new position before it reports success.

use std::sync::Arc;

use arco_catalog::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use arco_core::storage::StorageBackend;
use arco_core::{Error, Result};

use crate::config::{IndexedCatalogConfig, indexed_catalog_from_env};

#[cfg(feature = "experimental-indexed-catalog")]
type Catalog = arco_catalog::catalog_authority::IndexedCatalog;
/// A build without the feature can never open one.
#[cfg(not(feature = "experimental-indexed-catalog"))]
type Catalog = std::convert::Infallible;

/// The indexed metastore whose permission position a command publishes.
pub struct PermissionPublisher {
    catalog: Catalog,
}

impl PermissionPublisher {
    /// Opens the metastore that `ARCO_INDEXED_CATALOG` names, if it is set.
    ///
    /// # Errors
    /// Refuses an invalid value, another metastore than the one of the workspace
    /// that the command changes, and an allocation that is not ready.
    pub async fn from_env(
        tenant: &str,
        workspace: &str,
        bucket: &str,
        data: &Arc<dyn StorageBackend>,
    ) -> Result<Option<Self>> {
        let Some(binding) = indexed_catalog_from_env()? else {
            return Ok(None);
        };
        let named = [
            &binding.tenant_id,
            &binding.workspace_id,
            &binding.metastore_id,
        ];
        if named != [tenant, workspace, workspace] {
            return Err(Error::InvalidInput(
                "ARCO_INDEXED_CATALOG names another metastore than this command".into(),
            ));
        }
        let registry = arco_storage::from_bucket(&binding.registry_bucket)?;
        let publisher = Self::open(&binding, bucket, registry, Arc::clone(data)).await?;
        Ok(Some(publisher))
    }

    /// Opens the allocation of `binding`, whose data is in `bucket`.
    ///
    /// # Errors
    /// Refuses a build without indexed metastores and an allocation that is not ready.
    #[cfg(feature = "experimental-indexed-catalog")]
    pub async fn open(
        binding: &IndexedCatalogConfig,
        bucket: &str,
        registry: Arc<dyn StorageBackend>,
        data: Arc<dyn StorageBackend>,
    ) -> Result<Self> {
        let opened = crate::routes::indexed_catalog::open_catalog(binding, bucket, registry, data);
        let (_, catalog) = opened.await?;
        Ok(Self { catalog })
    }

    /// Opens the allocation of `binding`, whose data is in `bucket`.
    ///
    /// # Errors
    /// Always, because this build has no indexed metastores.
    #[cfg(not(feature = "experimental-indexed-catalog"))]
    #[allow(clippy::unused_async, reason = "same signature as with the feature")]
    pub async fn open(
        _binding: &IndexedCatalogConfig,
        _bucket: &str,
        _registry: Arc<dyn StorageBackend>,
        _data: Arc<dyn StorageBackend>,
    ) -> Result<Self> {
        Err(Error::InvalidInput(
            "ARCO_INDEXED_CATALOG requires a build with the experimental-indexed-catalog feature"
                .into(),
        ))
    }

    /// Publishes the last entry of `ledger` in HEAD. It is safe to repeat.
    ///
    /// # Errors
    /// Fails if the ledger cannot be proven or HEAD is not proved to cover it.
    #[cfg(feature = "experimental-indexed-catalog")]
    pub async fn publish(
        &self,
        ledger: &MetastoreLedger,
    ) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        self.catalog.publish_permissions(ledger).await
    }

    /// Never runs, because this build cannot open a publisher.
    ///
    /// # Errors
    /// None.
    #[cfg(not(feature = "experimental-indexed-catalog"))]
    #[allow(clippy::unused_async, reason = "same signature as with the feature")]
    pub async fn publish(
        &self,
        _ledger: &MetastoreLedger,
    ) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        match self.catalog {}
    }
}
