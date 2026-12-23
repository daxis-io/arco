//! Interface only: delays, faults and the request log do nothing yet.
#![allow(dead_code)]

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::Result;
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Get,
    RangeGet,
    Head,
    CreatePut,
    ConditionalPut,
    Other,
}

pub enum Delay {
    Fixed(Duration),
    Samples(Vec<Duration>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Refused,
    Error(String),
    Abandoned,
}

#[derive(Clone, Debug)]
pub struct Request {
    pub kind: Kind,
    pub path: String,
    pub start: Duration,
    pub end: Option<Duration>,
    pub outcome: Option<Outcome>,
    pub store: Vec<Outcome>,
}

pub struct Pause;

impl Pause {
    pub async fn reached(&mut self) {}
    pub fn release(self) {}
}

pub struct LateWrite;

impl LateWrite {
    pub async fn land(self) -> Result<WriteResult> {
        Err(arco_core::Error::storage("not implemented"))
    }
}

pub struct Faults {
    inner: Arc<dyn StorageBackend>,
}

impl Faults {
    pub fn new(inner: Arc<dyn StorageBackend>, _seed: u64) -> Self {
        Self { inner }
    }
    pub fn with_delay(self, _kind: Kind, _delay: Delay) -> Self {
        self
    }
    pub fn pause_before_write(&self, _path: &str, _nth: usize) -> Pause {
        Pause
    }
    pub fn pause_after_write(&self, _path: &str, _nth: usize) -> Pause {
        Pause
    }
    pub fn lose_reply(&self, _path: &str, _nth: usize) {}
    pub fn fail_write(&self, _path: &str, _nth: usize) {}
    pub fn fail_write_and_land_later(&self, _path: &str, _nth: usize) -> LateWrite {
        LateWrite
    }
    pub fn deliver_twice(&self, _path: &str, _nth: usize) {}
    pub fn unfired(&self) -> usize {
        0
    }
    pub fn log(&self) -> Vec<Request> {
        Vec::new()
    }
    pub fn max_in_flight(&self) -> usize {
        0
    }
    pub fn longest_chain(&self) -> usize {
        0
    }
}

#[async_trait]
impl StorageBackend for Faults {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.inner.get(path).await
    }
    async fn get_bounded_with_meta(&self, path: &str, max: usize) -> Result<(Bytes, ObjectMeta)> {
        self.inner.get_bounded_with_meta(path, max).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, range).await
    }
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }
    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }
    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}
