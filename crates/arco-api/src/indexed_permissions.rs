//! Offline commands that change the permission ledger of an indexed metastore.
//!
//! An entry has no effect there until HEAD covers it, so such a command
//! publishes the new position before it reports success.

use std::sync::Arc;

use arco_catalog::metastore::ledger::MetastoreLedgerWatermark;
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
    #[cfg(feature = "experimental-indexed-catalog")]
    binding: IndexedCatalogConfig,
    #[cfg(feature = "experimental-indexed-catalog")]
    registry: Arc<dyn StorageBackend>,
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
        let opened = crate::routes::indexed_catalog::open_catalog(
            binding,
            bucket,
            Arc::clone(&registry),
            data,
            None,
        );
        let (_, catalog) = opened.await?;
        Ok(Self {
            catalog,
            binding: binding.clone(),
            registry,
        })
    }

    /// Borrow the exact metastore allocation and registry opened by this command.
    /// This keeps offline registration and publication on the same configuration.
    #[cfg(feature = "experimental-indexed-catalog")]
    pub fn allocation(&self) -> (&IndexedCatalogConfig, Arc<dyn StorageBackend>) {
        (&self.binding, Arc::clone(&self.registry))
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

    /// Publishes the last entry of the workspace ledger in HEAD. It is safe to repeat.
    ///
    /// # Errors
    /// Fails if the ledger cannot be proven or HEAD is not proved to cover it.
    #[cfg(feature = "experimental-indexed-catalog")]
    pub async fn publish(&self) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        self.catalog.publish_permissions().await
    }

    /// As [`Self::publish`], and only succeeds if HEAD covers `required`.
    ///
    /// # Errors
    /// As [`Self::publish`], and if the ledger no longer has `required`.
    #[cfg(feature = "experimental-indexed-catalog")]
    pub async fn publish_through(
        &self,
        required: Option<MetastoreLedgerWatermark>,
    ) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        self.catalog.publish_permissions_through(required).await
    }

    /// Never runs, because this build cannot open a publisher.
    ///
    /// # Errors
    /// None.
    #[cfg(not(feature = "experimental-indexed-catalog"))]
    #[allow(clippy::unused_async, reason = "same signature as with the feature")]
    pub async fn publish_through(
        &self,
        _required: Option<MetastoreLedgerWatermark>,
    ) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        match self.catalog {}
    }

    /// Never runs, because this build cannot open a publisher.
    ///
    /// # Errors
    /// None.
    #[cfg(not(feature = "experimental-indexed-catalog"))]
    #[allow(clippy::unused_async, reason = "same signature as with the feature")]
    pub async fn publish(&self) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        match self.catalog {}
    }
}
