//! Catalog-shaped operations over the bounded object journal.

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ProbeError;
use crate::journal::{Change, ObjectJournalAuthority, RevisionToken};

/// One catalog table row stored by the journal arm.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalTable {
    /// Stable table identity.
    pub id: String,
    /// Schema containing the table.
    pub schema_id: String,
    /// Current table name.
    pub name: String,
}

/// Result of a catalog journal mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogCommit {
    /// Exact journal revision selected by the mutation.
    pub token: RevisionToken,
    /// Stable table result.
    pub table: JournalTable,
    /// Whether this was an idempotent replay.
    pub duplicate: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Receipt {
    digest: String,
    table: JournalTable,
    action: String,
    old_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Intent {
    request_id: String,
    action: String,
    table_id: String,
}

/// Minimal catalog contract for the journal experiment.
pub struct CatalogJournalAuthority {
    journal: ObjectJournalAuthority,
}

impl CatalogJournalAuthority {
    /// Creates a catalog-shaped journal authority.
    pub fn new(journal: ObjectJournalAuthority) -> Self {
        Self { journal }
    }

    /// Initializes the journal HEAD.
    pub async fn initialize(&self) -> Result<(), ProbeError> {
        self.journal.initialize().await
    }

    /// Packs committed revisions for the maintenance phase.
    pub async fn pack(&self, count: usize) -> Result<(), ProbeError> {
        self.journal.pack(count).await
    }

    /// Consolidates selected immutable packs during maintenance.
    pub async fn consolidate_packs(&self) -> Result<(), ProbeError> {
        self.journal.consolidate_packs().await
    }

    /// Creates one table, retaining the receipt and projection intent in the same revision.
    pub async fn create_table(
        &self,
        schema_id: &str,
        name: &str,
        request_id: &str,
    ) -> Result<CatalogCommit, ProbeError> {
        let token = self.journal.latest_token().await?;
        let state = self.journal.read_at(&token).await?;
        let digest = digest("create", schema_id, name)?;
        if let Some(receipt) = receipt(&state, request_id)? {
            if receipt.digest != digest {
                return Err(ProbeError::Invariant(
                    "catalog request replay changed its payload".to_string(),
                ));
            }
            let committed = self
                .journal
                .commit_at(
                    &token,
                    request_id,
                    create_changes(request_id, digest, &receipt.table)?,
                )
                .await?;
            return Ok(CatalogCommit {
                token: committed.token,
                table: receipt.table,
                duplicate: true,
            });
        }
        let index = index_key(schema_id, name);
        if state.contains_key(&index) {
            return Err(ProbeError::Invariant(
                "catalog table name is already occupied".to_string(),
            ));
        }
        let table = JournalTable {
            id: stable_id(request_id),
            schema_id: schema_id.to_string(),
            name: name.to_string(),
        };
        let changes = create_changes(request_id, digest, &table)?;
        let committed = self.journal.commit_at(&token, request_id, changes).await?;
        Ok(CatalogCommit {
            token: committed.token,
            table,
            duplicate: committed.duplicate,
        })
    }

    /// Renames a table while retaining its stable identity.
    pub async fn rename_table(
        &self,
        schema_id: &str,
        old_name: &str,
        new_name: &str,
        request_id: &str,
    ) -> Result<CatalogCommit, ProbeError> {
        let token = self.journal.latest_token().await?;
        let state = self.journal.read_at(&token).await?;
        let digest = digest("rename", schema_id, &format!("{old_name}\0{new_name}"))?;
        if let Some(receipt) = receipt(&state, request_id)? {
            if receipt.digest != digest {
                return Err(ProbeError::Invariant(
                    "catalog request replay changed its payload".to_string(),
                ));
            }
            let old_name = receipt.old_name.as_deref().ok_or_else(|| {
                ProbeError::Invariant("rename receipt is missing its old name".to_string())
            })?;
            let committed = self
                .journal
                .commit_at(
                    &token,
                    request_id,
                    rename_changes(
                        schema_id,
                        old_name,
                        &receipt.table.name,
                        request_id,
                        digest,
                        &receipt.table,
                    )?,
                )
                .await?;
            return Ok(CatalogCommit {
                token: committed.token,
                table: receipt.table,
                duplicate: true,
            });
        }
        let old_index = index_key(schema_id, old_name);
        let new_index = index_key(schema_id, new_name);
        let table_id = state
            .get(&old_index)
            .ok_or_else(|| ProbeError::Invariant("catalog source table is missing".to_string()))?
            .to_vec();
        if state.contains_key(&new_index) {
            return Err(ProbeError::Invariant(
                "catalog table name is already occupied".to_string(),
            ));
        }
        let table_key = row_key(
            schema_id,
            std::str::from_utf8(&table_id).map_err(|_| {
                ProbeError::Invariant("catalog table ID is not valid UTF-8".to_string())
            })?,
        );
        let table: JournalTable =
            serde_json::from_slice(state.get(&table_key).ok_or_else(|| {
                ProbeError::Invariant("catalog table row is missing".to_string())
            })?)
            .map_err(|error| {
                ProbeError::Invariant(format!("catalog row decode failed: {error}"))
            })?;
        let renamed = JournalTable {
            name: new_name.to_string(),
            ..table
        };
        let changes = rename_changes(schema_id, old_name, new_name, request_id, digest, &renamed)?;
        let committed = self.journal.commit_at(&token, request_id, changes).await?;
        Ok(CatalogCommit {
            token: committed.token,
            table: renamed,
            duplicate: committed.duplicate,
        })
    }

    /// Reads the table-name index at an exact revision.
    pub async fn tables_at(
        &self,
        token: &RevisionToken,
        schema_id: &str,
    ) -> Result<BTreeMap<String, String>, ProbeError> {
        let state = self.journal.read_at(token).await?;
        let prefix = format!("catalog/index/{}/", hex::encode(schema_id));
        Ok(state
            .into_iter()
            .filter_map(|(key, value)| {
                key.strip_prefix(&prefix).map(|name| {
                    (
                        decode_component(name),
                        String::from_utf8_lossy(&value).into(),
                    )
                })
            })
            .collect())
    }
}

fn create_changes(
    request_id: &str,
    digest: String,
    table: &JournalTable,
) -> Result<Vec<Change>, ProbeError> {
    let receipt = Receipt {
        digest,
        table: table.clone(),
        action: "create".to_string(),
        old_name: None,
    };
    let intent = Intent {
        request_id: request_id.to_string(),
        action: "create".to_string(),
        table_id: table.id.clone(),
    };
    Ok(vec![
        Change::Put {
            key: index_key(&table.schema_id, &table.name),
            value: Bytes::from(table.id.clone()),
        },
        Change::Put {
            key: row_key(&table.schema_id, &table.id),
            value: json_bytes(table)?,
        },
        Change::Put {
            key: receipt_key(request_id),
            value: json_bytes(&receipt)?,
        },
        Change::Put {
            key: intent_key(request_id),
            value: json_bytes(&intent)?,
        },
    ])
}

fn rename_changes(
    schema_id: &str,
    old_name: &str,
    new_name: &str,
    request_id: &str,
    digest: String,
    table: &JournalTable,
) -> Result<Vec<Change>, ProbeError> {
    let receipt = Receipt {
        digest,
        table: table.clone(),
        action: "rename".to_string(),
        old_name: Some(old_name.to_string()),
    };
    let intent = Intent {
        request_id: request_id.to_string(),
        action: "rename".to_string(),
        table_id: table.id.clone(),
    };
    Ok(vec![
        Change::Delete {
            key: index_key(schema_id, old_name),
        },
        Change::Put {
            key: index_key(schema_id, new_name),
            value: Bytes::from(table.id.clone()),
        },
        Change::Put {
            key: row_key(schema_id, &table.id),
            value: json_bytes(table)?,
        },
        Change::Put {
            key: receipt_key(request_id),
            value: json_bytes(&receipt)?,
        },
        Change::Put {
            key: intent_key(request_id),
            value: json_bytes(&intent)?,
        },
    ])
}

fn receipt(
    state: &BTreeMap<String, Bytes>,
    request_id: &str,
) -> Result<Option<Receipt>, ProbeError> {
    state
        .get(&receipt_key(request_id))
        .map(|bytes| {
            serde_json::from_slice(bytes)
                .map_err(|error| ProbeError::Invariant(format!("receipt decode failed: {error}")))
        })
        .transpose()
}

fn json_bytes<T: Serialize>(value: &T) -> Result<Bytes, ProbeError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| ProbeError::Invariant(format!("catalog encoding failed: {error}")))
}

fn digest(action: &str, schema_id: &str, name: &str) -> Result<String, ProbeError> {
    let mut hasher = Sha256::new();
    hasher.update(action.as_bytes());
    hasher.update([0]);
    hasher.update(schema_id.as_bytes());
    hasher.update([0]);
    hasher.update(name.as_bytes());
    Ok(hex::encode(hasher.finalize()))
}

fn stable_id(request_id: &str) -> String {
    let digest = hex::encode(Sha256::digest(request_id.as_bytes()));
    format!("table-{}", &digest[..16])
}

fn component(value: &str) -> String {
    hex::encode(value.as_bytes())
}

fn decode_component(value: &str) -> String {
    hex::decode(value)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_else(|| value.to_string())
}

fn index_key(schema_id: &str, name: &str) -> String {
    format!(
        "catalog/index/{}/{}/",
        component(schema_id),
        component(name)
    )
    .trim_end_matches('/')
    .to_string()
}

fn row_key(schema_id: &str, table_id: &str) -> String {
    format!(
        "catalog/row/{}/{}",
        component(schema_id),
        component(table_id)
    )
}

fn receipt_key(request_id: &str) -> String {
    format!("catalog/receipt/{}", component(request_id))
}

fn intent_key(request_id: &str) -> String {
    format!("catalog/intent/{}", component(request_id))
}
