//! Publishes the initial metadata and pointer of a newly created table.
//!
//! The catalog entry, the metadata file and the pointer are separate writes, so
//! a create can stop between them and its retry can run while it is still
//! going. The rules that keep both safe (#902):
//!
//! - Every write is conditional, so nothing that exists is overwritten.
//! - A replay finishes the writes that are missing and removes only a pointer
//!   that it wrote itself for a table that is already dropped.
//! - Only the request that created the catalog entry rolls it back, by table
//!   ID. When its key is recorded, a failed write is left for the retry, which
//!   may already have finished the table.

use arco_catalog::write_options::WriteOptions;
use arco_catalog::{CatalogAuthority, CatalogError, Table, TableExpectation, TableRegistration};
use arco_core::ScopedStorage;
use arco_core::error::Error as StorageError;
use arco_core::storage::{WritePrecondition, WriteResult};
use bytes::Bytes;
use uuid::Uuid;

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::pointer::{IcebergTablePointer, resolve_effective_metadata_location};
use crate::routes::load_metadata::load_metadata;
use crate::routes::utils::is_iceberg_table;
use crate::transactions::TransactionStoreImpl;
use crate::types::TableMetadata;

/// The metadata a create returns.
pub(super) struct PublishedTable {
    pub(super) metadata_location: String,
    pub(super) metadata: TableMetadata,
    pub(super) etag: String,
}

/// What the table's pointer path holds.
enum ExistingPointer {
    Missing,
    /// Not a pointer of this table.
    Foreign,
    Own {
        pointer: Box<IcebergTablePointer>,
        etag: String,
    },
}

/// The pending publication of one registered table.
pub(super) struct TablePublication<'a> {
    pub(super) ctx: &'a IcebergRequestContext,
    pub(super) storage: &'a ScopedStorage,
    pub(super) catalog: &'a CatalogAuthority,
    pub(super) namespace: &'a str,
    pub(super) registration: &'a TableRegistration,
    pub(super) table_uuid: Uuid,
    /// The initial metadata this request asks for.
    pub(super) metadata: TableMetadata,
    pub(super) metadata_path: String,
    pub(super) metadata_location: String,
}

impl TablePublication<'_> {
    /// Writes the metadata file and the pointer that do not exist yet, and
    /// returns the table's current metadata.
    pub(super) async fn publish(self) -> IcebergResult<PublishedTable> {
        if self.registration.replayed {
            match self.existing_pointer().await? {
                ExistingPointer::Own { pointer, etag } => {
                    self.ensure_same_request().await?;
                    return self.current(&pointer, etag).await;
                }
                ExistingPointer::Foreign => return Err(pointer_exists()),
                ExistingPointer::Missing => {}
            }
        }

        let wrote_metadata = match self.write_metadata().await {
            Ok(wrote) => wrote,
            Err(error) => {
                self.roll_back_failed_write(false).await;
                return Err(error);
            }
        };

        let pointer = IcebergTablePointer::new(self.table_uuid, self.metadata_location.clone());
        let pointer_bytes = serde_json::to_vec(&pointer).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize pointer: {e}"),
        })?;
        let written = self
            .storage
            .put_raw(
                &self.pointer_path(),
                Bytes::from(pointer_bytes),
                WritePrecondition::DoesNotExist,
            )
            .await;
        match written {
            Ok(WriteResult::Success { version }) => {
                if self.registration.replayed {
                    self.ensure_not_dropped().await?;
                }
                if wrote_metadata {
                    Ok(PublishedTable {
                        metadata_location: self.metadata_location,
                        metadata: self.metadata,
                        etag: version,
                    })
                } else {
                    self.current(&pointer, version).await
                }
            }
            Ok(WriteResult::PreconditionFailed { .. }) => {
                // Only a request with the same recorded key can have completed
                // this table in the meantime.
                if self.registration.key_recorded
                    && let ExistingPointer::Own { pointer, etag } = self.existing_pointer().await?
                {
                    return self.current(&pointer, etag).await;
                }
                if !self.registration.replayed {
                    self.roll_back(wrote_metadata).await;
                }
                Err(pointer_exists())
            }
            Err(e) => {
                self.roll_back_failed_write(wrote_metadata).await;
                Err(IcebergError::Internal {
                    message: format!("Failed to write pointer: {e}"),
                })
            }
        }
    }

    fn pointer_path(&self) -> String {
        IcebergTablePointer::storage_path(&self.table_uuid)
    }

    /// Writes the initial metadata file. Returns false when a request with the
    /// same key and body had already written it.
    async fn write_metadata(&self) -> IcebergResult<bool> {
        let bytes = serde_json::to_vec(&self.metadata).map_err(|e| IcebergError::Internal {
            message: format!("Failed to serialize metadata: {e}"),
        })?;
        let written = self
            .storage
            .put_raw(
                &self.metadata_path,
                Bytes::from(bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .map_err(|e| IcebergError::Internal {
                message: format!("Failed to write metadata: {e}"),
            })?;
        if matches!(written, WriteResult::Success { .. }) {
            return Ok(true);
        }
        self.ensure_same_request().await?;
        Ok(false)
    }

    /// Refuses a reused key whose body asks for a different table.
    ///
    /// The catalog compares only what the catalog entry records. The schema,
    /// partition spec and sort order exist only in the initial metadata file,
    /// which no commit rewrites.
    async fn ensure_same_request(&self) -> IcebergResult<()> {
        let bytes = match self.storage.get_raw(&self.metadata_path).await {
            Ok(bytes) => bytes,
            Err(StorageError::NotFound(_)) => {
                return Err(request_failed(
                    "the initial metadata of the table created with this Idempotency-Key no \
                     longer exists, so the request cannot be matched to it; load the table instead",
                ));
            }
            Err(e) => return Err(storage_error(&e)),
        };
        let mut initial: TableMetadata =
            serde_json::from_slice(&bytes).map_err(|e| invalid_initial_metadata(&e))?;
        initial.last_updated_ms = self.metadata.last_updated_ms;
        let initial = serde_json::to_value(&initial).map_err(|e| invalid_initial_metadata(&e))?;
        let requested =
            serde_json::to_value(&self.metadata).map_err(|e| invalid_initial_metadata(&e))?;
        if initial == requested {
            Ok(())
        } else {
            Err(request_failed(
                "Idempotency-Key already used with different request body",
            ))
        }
    }

    async fn existing_pointer(&self) -> IcebergResult<ExistingPointer> {
        let path = self.pointer_path();
        let Some(head) = self
            .storage
            .head_raw(&path)
            .await
            .map_err(|e| storage_error(&e))?
        else {
            return Ok(ExistingPointer::Missing);
        };
        let bytes = match self.storage.get_raw(&path).await {
            Ok(bytes) => bytes,
            Err(StorageError::NotFound(_)) => return Ok(ExistingPointer::Missing),
            Err(e) => return Err(storage_error(&e)),
        };
        Ok(serde_json::from_slice::<IcebergTablePointer>(&bytes)
            .ok()
            .filter(|pointer| pointer.table_uuid == self.table_uuid)
            .map_or(ExistingPointer::Foreign, |pointer| ExistingPointer::Own {
                pointer: Box::new(pointer),
                etag: head.etag.unwrap_or(head.version),
            }))
    }

    /// Loads the metadata that `pointer` selects, as a table load does.
    async fn current(
        &self,
        pointer: &IcebergTablePointer,
        etag: String,
    ) -> IcebergResult<PublishedTable> {
        pointer
            .validate_version()
            .map_err(|e| IcebergError::Internal {
                message: e.to_string(),
            })?;
        let transactions = TransactionStoreImpl::scoped(std::sync::Arc::new(self.storage.clone()));
        let effective = resolve_effective_metadata_location(pointer, &transactions).await?;
        let metadata = load_metadata(self.storage, self.ctx, pointer, &effective).await?;
        Ok(PublishedTable {
            metadata_location: effective.metadata_location,
            metadata,
            etag,
        })
    }

    /// Checks, after a replay wrote a missing pointer, that no drop ran in the
    /// meantime. Such a drop has already looked for the pointer, and the ID is
    /// never used again, so the pointer this request wrote is removed.
    async fn ensure_not_dropped(&self) -> IcebergResult<()> {
        let table = &self.registration.table;
        if live_table(self.catalog, self.namespace, table)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let path = self.pointer_path();
        if let Err(e) = self.storage.delete(&path).await {
            tracing::warn!(error = %e, path = %path, "Failed to delete the pointer of a dropped table");
        }
        Err(table_changed())
    }

    /// Rolls back after a failed write, unless a retry can finish the table.
    async fn roll_back_failed_write(&self, wrote_metadata: bool) {
        if !self.registration.replayed && !self.registration.key_recorded {
            self.roll_back(wrote_metadata).await;
        }
    }

    /// Removes the catalog entry this request created, then the metadata file
    /// if this request wrote it. The file stays when the entry is no longer
    /// this table's: a drop keeps metadata, and so must a rollback after it.
    async fn roll_back(&self, wrote_metadata: bool) {
        let table = &self.registration.table;
        if let Err(e) = self
            .catalog
            .drop_native_table_expecting(
                self.namespace,
                &table.name,
                TableExpectation::Existing(table.id.clone()),
                WriteOptions::default(),
            )
            .await
        {
            tracing::warn!(error = %e, table_id = %table.id, "Failed to rollback catalog entry of a failed table create");
            return;
        }
        if wrote_metadata && let Err(e) = self.storage.delete(&self.metadata_path).await {
            tracing::warn!(error = %e, path = %self.metadata_path, "Failed to rollback metadata file of a failed table create");
        }
    }
}

/// Resolves a replayed registration to the live table.
///
/// The control/v1 authority replays the recorded result even after the table
/// was dropped or replaced. The legacy authority refuses that itself, with the
/// same error.
pub(super) async fn live_replayed_table(
    catalog: &CatalogAuthority,
    namespace: &str,
    replayed: &Table,
) -> IcebergResult<Table> {
    live_table(catalog, namespace, replayed)
        .await?
        .ok_or_else(table_changed)
}

async fn live_table(
    catalog: &CatalogAuthority,
    namespace: &str,
    table: &Table,
) -> IcebergResult<Option<Table>> {
    Ok(catalog
        .get_native_table(namespace, &table.name)
        .await
        .map_err(IcebergError::from)?
        .filter(|live| live.id == table.id && is_iceberg_table(live.format.as_deref())))
}

fn table_changed() -> IcebergError {
    request_failed(
        "the table created by this request was deleted or replaced since it was created; use a \
         new Idempotency-Key to create it again",
    )
}

fn request_failed(message: &str) -> IcebergError {
    IcebergError::from(CatalogError::RequestFailed {
        http_status: 409,
        message: message.to_string(),
    })
}

fn pointer_exists() -> IcebergError {
    IcebergError::Conflict {
        message: "Table pointer already exists".to_string(),
        error_type: "AlreadyExistsException",
    }
}

fn storage_error(error: &StorageError) -> IcebergError {
    IcebergError::Internal {
        message: error.to_string(),
    }
}

fn invalid_initial_metadata(error: &serde_json::Error) -> IcebergError {
    IcebergError::Internal {
        message: format!("Failed to compare initial table metadata: {error}"),
    }
}
