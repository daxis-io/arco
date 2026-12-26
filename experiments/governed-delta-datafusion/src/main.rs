//! External delta-rs reader with an ObjectStore backed by the Arco preview client.

use std::error::Error;
use std::fmt;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use base64::{Engine, engine::general_purpose::STANDARD};
use datafusion::arrow::json::ArrayWriter;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use deltalake::DeltaTableBuilder;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use serde_json::{Value, json};

#[derive(Debug, Default)]
struct ArcoPreviewStore(Mutex<()>);

impl fmt::Display for ArcoPreviewStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Arco governed Delta preview")
    }
}

fn store_error(error: impl Into<Box<dyn Error + Send + Sync>>) -> object_store::Error {
    object_store::Error::Generic {
        store: "Arco governed Delta preview",
        source: error.into(),
    }
}

fn unsupported<T>() -> Result<T> {
    Err(object_store::Error::NotSupported {
        source: "unsupported operation for the read-only preview store".into(),
    })
}

impl ArcoPreviewStore {
    // Serialize requests on the private pipe so concurrent scans cannot mix responses.
    fn request(&self, request: Value) -> Result<Value> {
        let _guard = self
            .0
            .lock()
            .map_err(|_| store_error("preview pipe poisoned"))?;
        let mut out = io::stdout().lock();
        writeln!(out, "{request}").map_err(store_error)?;
        out.flush().map_err(store_error)?;
        let mut line = String::new();
        io::stdin().read_line(&mut line).map_err(store_error)?;
        serde_json::from_str(&line).map_err(store_error)
    }
}

fn object_meta(value: &Value) -> Result<ObjectMeta> {
    let path = value["path"]
        .as_str()
        .ok_or_else(|| store_error("missing object path"))?;
    Ok(ObjectMeta {
        location: Path::parse(path).map_err(store_error)?,
        last_modified: Default::default(),
        size: value["byte_size"]
            .as_u64()
            .ok_or_else(|| store_error("missing object size"))?,
        e_tag: Some(
            value["sha256"]
                .as_str()
                .ok_or_else(|| store_error("missing object digest"))?
                .to_owned(),
        ),
        version: None,
    })
}

#[async_trait::async_trait]
impl ObjectStore for ArcoPreviewStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.version.is_some() {
            return unsupported();
        }
        let object = self.request(json!({"op": "head", "path": location.as_ref()}))?;
        if object.is_null() {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "not in the Arco pin".into(),
            });
        }
        let meta = object_meta(&object)?;
        options.check_preconditions(&meta)?;
        let range = if options.head {
            0..0
        } else if let Some(range) = options.range {
            range.as_range(meta.size).map_err(store_error)?
        } else {
            0..meta.size
        };
        let payload = if range.is_empty() {
            GetResultPayload::Stream(stream::empty().boxed())
        } else {
            let data = self.request(json!({
                "op": "range", "path": location.as_ref(), "start": range.start, "end": range.end,
            }))?;
            let bytes = STANDARD
                .decode(
                    data.as_str()
                        .ok_or_else(|| store_error("missing range data"))?,
                )
                .map_err(store_error)?;
            GetResultPayload::Stream(stream::once(async { Ok(bytes.into()) }).boxed())
        };
        Ok(GetResult {
            payload,
            meta,
            range,
            attributes: Default::default(),
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let result = self.request(json!({"op": "list"})).and_then(|value| {
            let entries = value
                .as_array()
                .ok_or_else(|| store_error("missing object list"))?;
            entries.iter().map(object_meta).collect::<Result<Vec<_>>>()
        });
        match result {
            Ok(entries) => {
                let prefix = prefix.cloned().unwrap_or_default();
                stream::iter(
                    entries
                        .into_iter()
                        .filter(move |meta| meta.location.prefix_matches(&prefix))
                        .map(Ok),
                )
                .boxed()
            }
            Err(error) => stream::once(async { Err(error) }).boxed(),
        }
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        unsupported()
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        unsupported()
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        unsupported()
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        paths.and_then(|_| async { unsupported() }).boxed()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        unsupported()
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> std::result::Result<(), Box<dyn Error>> {
    let [version, alias, sql]: [String; 3] = std::env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| "expected version, alias and SQL")?;
    let version = version.parse()?;
    let store = Arc::new(ArcoPreviewStore::default());
    // This URI is a registry key. All its I/O goes through the supplied backend.
    let uri = "memory:///";
    let table = DeltaTableBuilder::from_url(uri.parse()?)?
        .with_storage_backend(store.clone(), uri.parse()?)
        .with_version(version)
        .load()
        .await?;
    if table.version() != Some(version) {
        return Err("delta-rs loaded a different version".into());
    }
    let delta_table_id = table.snapshot()?.metadata().id();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table(&alias, table.table_provider().await?)?;
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let physical_plan = displayable(plan.as_ref()).indent(false).to_string();
    store.request(json!({"op": "execute"}))?;
    let batches = collect(plan, ctx.task_ctx()).await?;
    let mut writer = ArrayWriter::new(Vec::new());
    writer.write_batches(&batches.iter().collect::<Vec<_>>())?;
    writer.finish()?;
    let rows: Value = serde_json::from_slice(&writer.into_inner())?;
    store.request(json!({"op": "result", "result": {
        "delta_table_id": delta_table_id, "delta_version": version, "physical_plan": physical_plan,
        "rows": rows,
    }}))?;
    Ok(())
}
