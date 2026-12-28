//! One immutable analytical cut per branch incarnation, for local integration.
//!
//! The two small objects are physically retained in the same conditional write as
//! their descriptor. No latest-table reads, asynchronous pin installation, or
//! delete/recreate window. Release replaces the bundle with a permanent fence.
//! The trusted host supplies authorized scope and branch digests and attests
//! that both inputs came from the named `PostgreSQL` cut.

use std::sync::Arc;

use arco_core::{
    ScopedStorage, WritePrecondition, WriteResult, canonical_json::to_canonical_bytes,
    managed_delta_snapshot::is_snapshot_digest, storage::StorageBackend,
};
use arrow::datatypes::DataType;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::Utc;
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Type};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// Includes both base64-encoded files and the complete descriptor.
pub const MAX_RECORD: usize = 3 * 1024 * 1024;
const PATH: &str = "analytical-publications/v1/selected.json";
const MAX_FILE: usize = 1 << 20;
const MAX_ROWS: usize = 4096;
const SCHEMA: &str = "amount_cents:int64:required:v1";
const INTEGRITY: &str = "INTEGRITY";
const UNAVAILABLE: &str = "UNAVAILABLE";
const CONFLICT: &str = "CONFLICT";
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair<T> {
    orders: T,
    refunds: T,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    table_id: String,
    name: String,
    schema: String,
    rows: usize,
    bytes: usize,
    sha256: String,
    cut_sha256: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    version: u8,
    scope: String,
    branch: String,
    cut_sha256: String,
    expires_ms: i64,
    tables: Pair<Member>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Publish {
        publication: Box<Publication>,
        objects: Pair<String>,
    },
    Open {
        scope: String,
        branch: String,
        publication_sha256: String,
    },
    Release {
        scope: String,
        branch: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Record {
    Retained {
        publication_sha256: String,
        publication: Box<Publication>,
        objects: Pair<String>,
    },
    Released {
        scope: String,
        branch: String,
    },
}

fn canonical_digest(value: &impl Serialize) -> Result<String> {
    let bytes = to_canonical_bytes(value).map_err(|_| INTEGRITY)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    // Serde also accepts positional arrays for named structs. The closed v1
    // grammar permits no array and no '[' in any of its ASCII string alphabets.
    if bytes.contains(&b'[') {
        return Err(INTEGRITY);
    }
    serde_json::from_slice(bytes).map_err(|_| INTEGRITY)
}

fn check_parquet(bytes: Bytes, rows: usize) -> Result<()> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|_| INTEGRITY)?;
    let [group] = reader.metadata().row_groups() else {
        return Err(INTEGRITY);
    };
    let [column] = group.columns() else {
        return Err(INTEGRITY);
    };
    let [field] = reader.schema().fields().as_ref() else {
        return Err(INTEGRITY);
    };
    let descriptor = column.column_descr();
    if field.name() != "amount_cents"
        || field.data_type() != &DataType::Int64
        || field.is_nullable()
        || descriptor.physical_type() != Type::INT64
        || descriptor.max_def_level() != 0
        || descriptor.max_rep_level() != 0
        || descriptor.path().parts() != ["amount_cents"]
        || column.file_path().is_some()
        || !(1..=4_194_304).contains(&column.uncompressed_size())
        || usize::try_from(column.num_values()) != Ok(rows)
        || column.num_values() != group.num_rows()
        || group.num_rows() != reader.metadata().file_metadata().num_rows()
    {
        return Err(INTEGRITY);
    }
    let mut seen = 0;
    for batch in reader
        .with_batch_size(MAX_ROWS)
        .build()
        .map_err(|_| INTEGRITY)?
    {
        let batch = batch.map_err(|_| INTEGRITY)?;
        if batch.column(0).null_count() != 0 || batch.num_rows() > rows - seen {
            return Err(INTEGRITY);
        }
        seen += batch.num_rows();
    }
    if seen != rows {
        return Err(INTEGRITY);
    }
    Ok(())
}

impl Publication {
    fn verify(&self, objects: &Pair<String>) -> Result<String> {
        if self.version != 1 || !is_snapshot_digest(&self.cut_sha256) {
            return Err(INTEGRITY);
        }
        for (name, member, encoded) in [
            ("orders", &self.tables.orders, &objects.orders),
            ("refunds", &self.tables.refunds, &objects.refunds),
        ] {
            if !(1..=MAX_ROWS).contains(&member.rows)
                || !(1..=MAX_FILE).contains(&member.bytes)
                || encoded.len() > MAX_FILE.div_ceil(3) * 4
            {
                return Err("LIMIT");
            }
            let bytes = STANDARD.decode(encoded).map_err(|_| INTEGRITY)?;
            if member.name != name
                || member.schema != SCHEMA
                || member.cut_sha256 != self.cut_sha256
                || member.table_id != canonical_digest(&[&self.scope, &self.branch, name])?
                || bytes.len() != member.bytes
                || member.sha256 != hex::encode(Sha256::digest(&bytes))
            {
                return Err(INTEGRITY);
            }
            check_parquet(Bytes::from(bytes), member.rows)?;
        }
        self.live()?;
        canonical_digest(self)
    }

    fn live(&self) -> Result<()> {
        if Utc::now().timestamp_millis() >= self.expires_ms {
            Err("EXPIRED")
        } else {
            Ok(())
        }
    }
}

fn storage(backend: Arc<dyn StorageBackend>, scope: &str, branch: &str) -> Result<ScopedStorage> {
    if !is_snapshot_digest(scope) || !is_snapshot_digest(branch) {
        return Err(INTEGRITY);
    }
    ScopedStorage::new(backend, scope, branch).map_err(|_| INTEGRITY)
}

async fn selected(store: &ScopedStorage) -> Result<Option<(Record, String)>> {
    match store.get_bounded_with_meta(PATH, MAX_RECORD).await {
        Ok((bytes, meta)) => {
            let record: Record = decode(&bytes)?;
            let (scope, branch) = match &record {
                Record::Retained { publication, .. } => (&publication.scope, &publication.branch),
                Record::Released { scope, branch } => (scope, branch),
            };
            if scope != store.tenant_id()
                || branch != store.workspace_id()
                || meta.version.is_empty()
            {
                return Err(INTEGRITY);
            }
            Ok(Some((record, meta.version)))
        }
        Err(arco_core::Error::NotFound(_)) => Ok(None),
        Err(_) => Err(UNAVAILABLE),
    }
}

async fn write(
    store: &ScopedStorage,
    record: &Record,
    condition: WritePrecondition,
) -> Result<WriteResult> {
    let bytes = serde_json::to_vec(record).map_err(|_| INTEGRITY)?;
    if bytes.len() > MAX_RECORD {
        return Err("LIMIT");
    }
    store
        .put_raw(PATH, Bytes::from(bytes), condition)
        .await
        .map_err(|_| UNAVAILABLE)
}

async fn open(store: &ScopedStorage, expected: &str) -> Result<Value> {
    if !is_snapshot_digest(expected) {
        return Err(INTEGRITY);
    }
    let (record, _) = selected(store).await?.ok_or("NOT_FOUND")?;
    let Record::Retained {
        publication_sha256,
        publication,
        objects,
    } = record
    else {
        return Err(CONFLICT);
    };
    if publication.verify(&objects)? != publication_sha256 {
        return Err(INTEGRITY);
    }
    if publication_sha256 != expected {
        return Err(CONFLICT);
    }
    let reply = json!({"ok":true,"publication_sha256":publication_sha256,
                       "publication":publication,"objects":objects});
    publication.live()?;
    Ok(reply)
}

async fn release(store: &ScopedStorage, fence: &Record) -> Result<Value> {
    // Only absent -> retained -> released transitions are legal. A publish
    // can beat a create-only release once. Another release is idempotent.
    for _ in 0..3 {
        let condition = match selected(store).await? {
            Some((Record::Released { .. }, _)) => return Ok(json!({"ok":true})),
            Some((Record::Retained { .. }, version)) => WritePrecondition::MatchesVersion(version),
            None => WritePrecondition::DoesNotExist,
        };
        if matches!(
            write(store, fence, condition).await?,
            WriteResult::Success { .. }
        ) {
            return Ok(json!({"ok":true}));
        }
    }
    Err(UNAVAILABLE)
}

async fn execute(backend: Arc<dyn StorageBackend>, request: Request) -> Result<Value> {
    match request {
        Request::Publish {
            publication,
            objects,
        } => {
            let store = storage(backend, &publication.scope, &publication.branch)?;
            let digest = publication.verify(&objects)?;
            let record = Record::Retained {
                publication_sha256: digest.clone(),
                publication,
                objects,
            };
            // Success and precondition failure both require an independent exact read.
            write(&store, &record, WritePrecondition::DoesNotExist).await?;
            open(&store, &digest).await
        }
        Request::Open {
            scope,
            branch,
            publication_sha256,
        } => open(&storage(backend, &scope, &branch)?, &publication_sha256).await,
        Request::Release { scope, branch } => {
            let store = storage(backend, &scope, &branch)?;
            release(&store, &Record::Released { scope, branch }).await
        }
    }
}

/// Handles one authorized v1 JSON request.
///
/// Requires atomic, strongly consistent conditional writes and bounded reads
/// binding the returned version to the body.
/// Never expose this trusted-host adapter directly to an unauthenticated caller.
pub async fn handle(backend: Arc<dyn StorageBackend>, input: &[u8]) -> Value {
    let reply = if input.len() > MAX_RECORD {
        Err("LIMIT")
    } else if let Ok(request) = decode(input) {
        execute(backend, request).await
    } else {
        Err(INTEGRITY)
    };
    reply.unwrap_or_else(|error| json!({"ok":false,"error":error}))
}
