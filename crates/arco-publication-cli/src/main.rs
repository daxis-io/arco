//! Local owner for two-table publications.
//!
//! Requires a private, durable directory
//! on one host with POSIX file locks, same-directory atomic rename and fsync.
//! The caller owns authorization. No request path is used as a filename.
use std::{
    fs::{self, File},
    io::{self, BufRead, Read, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use arco_catalog::analytical_publication::{MAX_RECORD, handle};
use arco_core::{
    Error, Result, WritePrecondition, WriteResult,
    storage::{ObjectMeta, StorageBackend},
};
use bytes::Bytes;
use sha2::{Digest, Sha256};

struct Local(PathBuf);

fn fault(_: io::Error) -> Error {
    Error::storage("local publication I/O unavailable")
}

fn digest(input: &[u8]) -> String {
    hex::encode(Sha256::digest(input))
}

impl Local {
    fn key(&self, path: &str) -> PathBuf {
        self.0.join(digest(path.as_bytes())).with_extension("json")
    }

    fn read(path: &str, key: &Path, limit: usize) -> Result<(Bytes, ObjectMeta)> {
        let file = File::open(key).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::NotFound(path.to_owned())
            } else {
                fault(error)
            }
        })?;
        let mut bytes = Vec::new();
        file.take((limit + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(fault)?;
        if bytes.len() > limit {
            return Err(Error::storage("publication exceeds local read bound"));
        }
        let meta = ObjectMeta {
            path: path.to_owned(),
            size: bytes.len() as u64,
            version: digest(&bytes),
            last_modified: None,
            etag: None,
        };
        Ok((Bytes::from(bytes), meta))
    }

    // Lock a stable sibling, never the inode that rename replaces.
    fn lock(key: &Path) -> Result<File> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(key.with_extension("lock"))
            .map_err(fault)?;
        file.lock().map_err(fault)?;
        Ok(file)
    }

    fn sync(&self) -> Result<()> {
        File::open(&self.0)
            .and_then(|dir| dir.sync_all())
            .map_err(fault)
    }
}

#[async_trait::async_trait]
impl StorageBackend for Local {
    async fn get_bounded_with_meta(&self, path: &str, limit: usize) -> Result<(Bytes, ObjectMeta)> {
        let key = self.key(path);
        // Reads of missing branches leave no permanent lock files.
        if !key.try_exists().map_err(fault)? {
            return Err(Error::NotFound(path.to_owned()));
        }
        let _guard = Self::lock(&key)?;
        // Complete a rename interrupted between publication and directory sync.
        self.sync()?;
        Self::read(path, &key, limit.min(MAX_RECORD))
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        let key = self.key(path);
        let _guard = Self::lock(&key)?;
        let version = match Self::read(path, &key, MAX_RECORD) {
            Ok((_, meta)) => Some(meta.version),
            Err(Error::NotFound(_)) => None,
            Err(error) => return Err(error),
        };
        let expected = match condition {
            WritePrecondition::DoesNotExist => None,
            WritePrecondition::MatchesVersion(token) => Some(token),
            WritePrecondition::None => {
                return Err(Error::UnsupportedOperation {
                    operation: "unconditional put",
                });
            }
        };
        if version != expected {
            return Ok(WriteResult::PreconditionFailed {
                current_version: version.unwrap_or_default(),
            });
        }
        let stage = key.with_extension("next");
        let mut file = File::create(&stage).map_err(fault)?;
        file.write_all(&bytes).map_err(fault)?;
        file.sync_all().map_err(fault)?;
        fs::rename(&stage, &key).map_err(fault)?;
        self.sync()?;
        Ok(WriteResult::Success {
            version: digest(&bytes),
        })
    }

    async fn get(&self, _path: &str) -> Result<Bytes> {
        Err(Error::UnsupportedOperation { operation: "get" })
    }
    async fn get_range(&self, _path: &str, _range: Range<u64>) -> Result<Bytes> {
        Err(Error::UnsupportedOperation {
            operation: "get_range",
        })
    }
    async fn list(&self, _prefix: &str) -> Result<Vec<ObjectMeta>> {
        Err(Error::UnsupportedOperation { operation: "list" })
    }
    async fn delete(&self, _path: &str) -> Result<()> {
        Err(Error::UnsupportedOperation {
            operation: "delete",
        })
    }
    async fn head(&self, _path: &str) -> Result<Option<ObjectMeta>> {
        Err(Error::UnsupportedOperation { operation: "head" })
    }
    async fn signed_url(&self, _path: &str, _expiry: Duration) -> Result<String> {
        Err(Error::UnsupportedOperation {
            operation: "signed_url",
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    let [flag, root] = args.as_slice() else {
        return Err(io::Error::other(
            "usage: arco_publication --root /absolute/path",
        ));
    };
    let path = PathBuf::from(root);
    if flag != "--root" || !path.is_absolute() {
        return Err(io::Error::other(
            "a private absolute --root directory is required",
        ));
    }
    fs::create_dir_all(&path)?;
    let owner = Arc::new(Local(path));
    let mut line = Vec::new();
    loop {
        let mut stdin = io::stdin().lock();
        line.clear();
        if stdin
            .by_ref()
            .take((MAX_RECORD + 2) as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            break;
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        } else if line.len() > MAX_RECORD {
            stdin.skip_until(b'\n')?;
        }
        drop(stdin);
        let reply = handle(owner.clone(), &line).await;
        let mut stdout = io::stdout().lock();
        serde_json::to_writer(&mut stdout, &reply)?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(())
}
