//! HEAD through the real S3 client and a loopback server, with the status codes
//! that a provider sends. No provider is contacted.

use std::collections::VecDeque;
use std::sync::atomic::AtomicUsize;

use arco_storage_object_store::{ObjectStoreBackend, no_automatic_request_retries};
use axum::extract::State;
use axum::response::Response;
use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};

use super::*;

enum Reply {
    /// 429. The write may have been applied all the same.
    Throttled { applied: bool },
    /// 409, which S3 can send while HEAD has not moved.
    Conflict,
}

/// A HEAD object with `ETag` conditions over the memory store.
struct Endpoint {
    data: Arc<Backend>,
    path: String,
    /// R2 names no version when an object is read.
    r2: bool,
    replies: Mutex<VecDeque<Reply>>,
    /// The condition and the body of every PUT.
    puts: Mutex<Vec<(String, Bytes)>>,
    gets: AtomicUsize,
}

impl Endpoint {
    async fn write(&self, (condition, body): (String, Bytes)) -> Response {
        let expected = condition.trim_matches('"');
        let version = etag(&body);
        match replace(&self.data, &self.path, body, expected).await {
            Ok(WriteResult::Success { version: id }) => Response::builder()
                .header("etag", format!("\"{version}\""))
                .header("x-amz-version-id", id)
                .body(Body::empty())
                .unwrap(),
            Ok(WriteResult::PreconditionFailed { .. }) => status(StatusCode::PRECONDITION_FAILED),
            Err(error) => panic!("loopback store: {error}"),
        }
    }

    fn conditions(&self) -> Vec<String> {
        let puts = self.puts.lock().unwrap();
        puts.iter()
            .map(|(condition, _)| condition.clone())
            .collect()
    }

    /// Delivers the first PUT again with its own condition, as a slow network would.
    async fn deliver_first(&self) -> StatusCode {
        let first = self.puts.lock().unwrap().first().unwrap().clone();
        self.write(first).await.status()
    }
}

fn status(code: StatusCode) -> Response {
    Response::builder()
        .status(code)
        .body(Body::empty())
        .unwrap()
}

async fn answer(State(endpoint): State<Arc<Endpoint>>, request: Request<Body>) -> Response {
    let (parts, body) = request.into_parts();
    if parts.method != "PUT" {
        endpoint.gets.fetch_add(1, Ordering::Relaxed);
        let read = endpoint
            .data
            .inner
            .get_bounded_with_meta(&endpoint.path, 1 << 20);
        let (bytes, meta) = read.await.unwrap();
        let mut response = Response::builder()
            .header("etag", format!("\"{}\"", etag(&bytes)))
            .header("content-length", bytes.len());
        if !endpoint.r2 {
            response = response.header("x-amz-version-id", meta.version);
        }
        return response.body(Body::from(bytes)).unwrap();
    }
    let condition = parts
        .headers
        .get("if-match")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let put = (condition, to_bytes(body, 1 << 20).await.unwrap());
    endpoint.puts.lock().unwrap().push(put.clone());
    let reply = endpoint.replies.lock().unwrap().pop_front();
    match reply {
        None => endpoint.write(put).await,
        Some(Reply::Conflict) => status(StatusCode::CONFLICT),
        Some(Reply::Throttled { applied }) => {
            if applied {
                assert_eq!(endpoint.write(put).await.status(), StatusCode::OK);
            }
            status(StatusCode::TOO_MANY_REQUESTS)
        }
    }
}

/// HEAD goes over the wire and every other object stays in memory.
struct Wire {
    data: Arc<Backend>,
    head: String,
    s3: ObjectStoreBackend,
}

impl Wire {
    fn store(&self, path: &str) -> &dyn StorageBackend {
        if path == self.head {
            &self.s3
        } else {
            self.data.as_ref()
        }
    }
}

#[async_trait]
impl StorageBackend for Wire {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.store(path).get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.store(path)
            .get_bounded_with_meta(path, max_bytes)
            .await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.store(path).get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.store(path).put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.store(path).delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.data.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<arco_core::storage::ListPage> {
        self.data.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.store(path).head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.store(path).signed_url(path, expiry).await
    }
}

/// `r2` must be set here: a loopback address does not select its tokens.
async fn open(r2: bool, replies: impl IntoIterator<Item = Reply>) -> (Recovery, Arc<Endpoint>) {
    let store = Metastore::registered(true).await;
    let head = format!("tenant={TENANT}/metastore={WORKSPACE}{HEAD}");
    let endpoint = Arc::new(Endpoint {
        data: store.data.clone(),
        path: head.clone(),
        r2,
        replies: Mutex::new(replies.into_iter().collect()),
        puts: Mutex::default(),
        gets: AtomicUsize::new(0),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let routes = Router::new().fallback(answer).with_state(endpoint.clone());
    tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let client: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(format!("http://{address}"))
            .with_allow_http(true)
            .with_region("us-east-1")
            .with_bucket_name("catalog")
            .with_access_key_id("loopback")
            .with_secret_access_key("loopback")
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(no_automatic_request_retries())
            .build()
            .unwrap(),
    );
    let mut s3 = ObjectStoreBackend::new_with_conditional_write_store(client.clone(), client, None)
        .with_conditional_request_conflicts();
    if r2 {
        s3 = s3.with_etag_version_tokens();
    }
    let data = store.data.clone();
    let case = Recovery::over(store, Arc::new(Wire { data, head, s3 })).await;
    assert!(
        endpoint.gets.load(Ordering::Relaxed) > 0,
        "HEAD never used HTTP"
    );
    (case, endpoint)
}

#[tokio::test]
async fn a_throttled_write_does_not_stop_the_next_create() {
    for r2 in [false, true] {
        let (case, endpoint) = open(r2, [Reply::Throttled { applied: false }]).await;
        assert_unknown(&case.create(SUBJECT, "k1", "sales").await);
        assert_eq!(endpoint.conditions().len(), 1, "the client sent it again");
        assert_created(&case.create(SUBJECT, "k2", "inventory").await);
        let conditions = endpoint.conditions();
        assert_eq!(conditions.len(), 2);
        assert_eq!(conditions[0], conditions[1], "HEAD had not moved");
        assert_eq!(
            endpoint.deliver_first().await,
            StatusCode::PRECONDITION_FAILED
        );
        assert_created(&case.create(SUBJECT, "k1", "sales").await);
        assert_eq!(case.writes(), ["failed", "landed", "landed"]);
        case.assert_committed(&["k2", "k1"]).await;
    }
}

#[tokio::test]
async fn a_throttled_write_that_was_applied_is_proved_by_one_read() {
    for r2 in [false, true] {
        let (case, endpoint) = open(r2, [Reply::Throttled { applied: true }]).await;
        assert_created(&case.create(SUBJECT, "k1", "sales").await);
        assert_eq!(endpoint.conditions().len(), 1);
        assert_eq!(case.writes(), ["failed"]);
        case.assert_committed(&["k1"]).await;
    }
}

#[tokio::test]
async fn a_follower_survives_a_conflict_on_a_head_that_has_not_moved() {
    for r2 in [false, true] {
        let replies = [Reply::Throttled { applied: false }, Reply::Conflict];
        let (case, endpoint) = open(r2, replies).await;
        assert_unknown(&case.create(SUBJECT, "k1", "sales").await);
        assert_created(&case.create(SUBJECT, "k2", "inventory").await);
        let conditions = endpoint.conditions();
        assert_eq!(conditions.len(), 3);
        assert!(conditions.iter().all(|sent| *sent == conditions[0]));
        assert_eq!(
            endpoint.deliver_first().await,
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(case.writes(), ["failed", "refused", "landed"]);
        case.assert_committed(&["k2"]).await;
    }
}
