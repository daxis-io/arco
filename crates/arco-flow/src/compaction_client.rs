//! Remote orchestration compaction client.
//!
//! Flow controller services (dispatcher, sweeper, automation) append orchestration events
//! to the ledger and must promptly trigger micro-compaction so Parquet projections stay
//! fresh for subsequent reconciliations.
//!
//! In cloud deployments, this is done via the `arco-flow-compactor` Cloud Run service.

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
use arco_core::orchestration_compaction::OrchestrationCompactRequest;
use arco_core::orchestration_compaction::OrchestrationCompactionResponse;
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
use std::sync::OnceLock;
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
use std::time::Duration;

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
use crate::error::{ConflictAnswer, WorkspaceRefusal};
use crate::error::{Error, Result};
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
use crate::orchestration::flow_service::{LEASE_EXPIRY_REFRESH_HEADER, LeaseExpiryRefresh};

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
const REQUEST_TIMEOUT: Duration = Duration::from_secs(6);
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
const METADATA_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
const UNCLASSIFIED_REFRESH: &str = "unclassified";

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
async fn capability_refresh_request(url: &str, route: &str) -> Result<reqwest::RequestBuilder> {
    let client = shared_http_client()?;
    let (compact_endpoint, bearer_token) = build_compactor_endpoint(url)?;
    let auth = build_auth_header(client, &compact_endpoint, bearer_token, METADATA_TIMEOUT).await?;
    let endpoint = format!(
        "{}/internal/{route}",
        compact_endpoint
            .strip_suffix("/compact")
            .unwrap_or(&compact_endpoint)
    );
    let mut request = client.post(endpoint).timeout(REQUEST_TIMEOUT);
    if let Some(auth) = auth {
        request = request.header(reqwest::header::AUTHORIZATION, auth);
    }
    Ok(request)
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
pub(crate) async fn refresh_remote_capability(url: &str, route: &str) -> Result<()> {
    let response = capability_refresh_request(url, route)
        .await?
        .send()
        .await
        .map_err(|error| Error::dispatch(format!("capability refresh request failed: {error}")))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    // Callers go on without the capability after any other failure. Only a refused
    // workspace must stop them, so only that answer keeps its type.
    let body = response.text().await.unwrap_or_default();
    if workspace_refusal(status, &body).is_some() {
        return Err(map_http_error(status, &body));
    }
    Err(Error::dispatch(format!(
        "capability refresh returned {status}"
    )))
}

/// What a remote compactor answered to a lease expiry refresh, for the log only.
/// `Display` holds a known code or `unclassified`, and the numeric status.
#[cfg_attr(
    not(any(feature = "gcp", feature = "test-utils", feature = "http-client")),
    allow(dead_code)
)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct LeaseExpiryRefreshAnswer {
    code: &'static str,
    status: u16,
}

impl std::fmt::Display for LeaseExpiryRefreshAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (status {})", self.code, self.status)
    }
}

/// Asks the remote compactor to publish the lease expiry marker.
///
/// Neither the answer nor an error carries text the remote side chose, because
/// callers log both. No decision may depend on the code in the answer. The one
/// exception is a compactor that refuses the whole workspace: that is the error
/// of its [`WorkspaceRefusal`], in fixed words, and it must stop the caller.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
pub(crate) async fn refresh_remote_lease_expiry(url: &str) -> Result<LeaseExpiryRefreshAnswer> {
    let response = capability_refresh_request(url, "refresh-fold-capability")
        .await
        // A metadata server's error can quote its response.
        .map_err(|_| {
            Error::dispatch(
                "lease expiry refresh was not sent: check the compactor URL and the identity token",
            )
        })?
        .send()
        .await
        // A transport error can quote a redirect target.
        .map_err(|error| {
            Error::dispatch(if error.is_timeout() {
                "lease expiry refresh timed out"
            } else {
                "lease expiry refresh got no response"
            })
        })?;
    let status = response.status();
    let answer = LeaseExpiryRefreshAnswer {
        code: lease_expiry_refresh_code(status, response.headers()),
        status: status.as_u16(),
    };
    if status.is_success() {
        return Ok(answer);
    }
    let body = response.text().await.unwrap_or_default();
    if let Some(refusal) = workspace_refusal(status, &body) {
        let words = refusal.words();
        return Err(refusal.error(format!("{words}: the compactor refused the workspace")));
    }
    Err(Error::dispatch(format!(
        "the compactor answered the lease expiry refresh with {answer}"
    )))
}

/// The known code in the answer. Anything else is `unclassified`: no header, as
/// from an older compactor or a proxy, more than one, an unknown value, or a
/// value the compactor does not send with this status.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn lease_expiry_refresh_code(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
) -> &'static str {
    let mut values = headers.get_all(LEASE_EXPIRY_REFRESH_HEADER).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return UNCLASSIFIED_REFRESH;
    };
    LeaseExpiryRefresh::ALL
        .into_iter()
        .find(|code| {
            code.as_str().as_bytes() == value.as_bytes()
                && code.statuses().contains(&status.as_u16())
        })
        .map_or(UNCLASSIFIED_REFRESH, LeaseExpiryRefresh::as_str)
}

#[cfg(not(any(feature = "gcp", feature = "test-utils", feature = "http-client")))]
pub(crate) async fn refresh_remote_lease_expiry(_url: &str) -> Result<LeaseExpiryRefreshAnswer> {
    Err(Error::configuration(
        "orchestration compaction requires an HTTP client feature",
    ))
}

#[cfg(not(any(feature = "gcp", feature = "test-utils", feature = "http-client")))]
pub(crate) async fn refresh_remote_capability(_url: &str, _route: &str) -> Result<()> {
    Err(Error::configuration(
        "orchestration compaction requires an HTTP client feature",
    ))
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
/// Request orchestration compaction using caller-held fencing data.
///
/// This is the ADR-034 PI-1 internal write contract used by API and flow
/// services when they append orchestration events while holding the shared
/// compaction lock.
///
/// # Errors
///
/// Returns an error if the HTTP request fails, the service returns a non-success
/// status, or the response cannot be decoded.
pub async fn compact_orchestration_events_fenced(
    url: &str,
    event_paths: Vec<String>,
    fencing_token: u64,
    lock_path: &str,
    request_id: Option<&str>,
) -> Result<OrchestrationCompactionResponse> {
    compact_orchestration_events_fenced_requiring(
        url,
        event_paths,
        fencing_token,
        lock_path,
        request_id,
        &std::collections::BTreeSet::new(),
    )
    .await
}

/// Requests fenced orchestration compaction of events that depend on fold capabilities.
///
/// A non-empty `required_fold_capabilities` is sent with the request. A
/// compactor that predates the field rejects the request instead of folding the
/// events, and a newer compactor rejects capabilities it does not implement.
///
/// # Errors
///
/// Returns an error if the HTTP request fails, the service returns a non-success
/// status, or the response cannot be decoded.
pub async fn compact_orchestration_events_fenced_requiring(
    url: &str,
    event_paths: Vec<String>,
    fencing_token: u64,
    lock_path: &str,
    request_id: Option<&str>,
    required_fold_capabilities: &std::collections::BTreeSet<String>,
) -> Result<OrchestrationCompactionResponse> {
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    if event_paths.is_empty() && required_fold_capabilities.is_empty() {
        return Ok(OrchestrationCompactionResponse {
            events_processed: 0,
            delta_id: None,
            manifest_id: String::new(),
            manifest_revision: String::new(),
            pointer_version: String::new(),
            visibility_status: arco_core::VisibilityStatus::Visible,
            repair_pending: false,
            published: false,
        });
    }

    publish_fenced_compaction(
        url,
        &event_paths,
        fencing_token,
        lock_path,
        request_id,
        required_fold_capabilities,
    )
    .await
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
pub(crate) async fn publish_fenced_compaction(
    url: &str,
    event_paths: &[String],
    fencing_token: u64,
    lock_path: &str,
    request_id: Option<&str>,
    required_fold_capabilities: &std::collections::BTreeSet<String>,
) -> Result<OrchestrationCompactionResponse> {
    const MAX_ATTEMPTS: usize = 3;
    let client = shared_http_client()?;

    let (endpoint, bearer_token) = build_compactor_endpoint(url)?;
    let auth_header = build_auth_header(client, &endpoint, bearer_token, METADATA_TIMEOUT).await?;

    // Basic retry for transient transport and server failures.
    let mut attempt = 0;

    loop {
        attempt += 1;

        let mut request = client
            .post(&endpoint)
            .json(&OrchestrationCompactRequest {
                event_paths: event_paths.to_vec(),
                fencing_token,
                lock_path: lock_path.to_string(),
                request_id: request_id.map(str::to_string),
                required_fold_capabilities: required_fold_capabilities.iter().cloned().collect(),
            })
            .timeout(REQUEST_TIMEOUT);

        if let Some(auth_header) = auth_header.as_deref() {
            request = request.header(reqwest::header::AUTHORIZATION, auth_header);
        }

        let response = request.send().await;

        match response {
            Ok(resp) if resp.status().is_success() => {
                return resp
                    .json::<OrchestrationCompactionResponse>()
                    .await
                    .map_err(|e| {
                        Error::dispatch(format!(
                            "failed to decode orchestration compaction response: {e}"
                        ))
                    });
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                // The compactor checks the fencing token again on each attempt, so an
                // overtaken caller is refused and a current one can still publish.
                let retryable = status.as_u16() == 429
                    || status.is_server_error()
                    || is_concurrent_publish(status, &body);

                if retryable && attempt < MAX_ATTEMPTS {
                    // Exponential backoff with a small deterministic cap.
                    let exponent = u32::try_from(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
                    let backoff_ms = 50_u64
                        .saturating_mul(2_u64.saturating_pow(exponent))
                        .min(500);
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    continue;
                }

                return Err(map_http_error(status, &body));
            }
            Err(err) => {
                // Don't retry timeouts: failing fast avoids wedging controllers.
                if err.is_timeout() {
                    return Err(Error::dispatch(format!(
                        "orchestration compaction request timed out: {err}"
                    )));
                }

                if attempt < MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }

                return Err(Error::dispatch(format!(
                    "orchestration compaction request failed: {err}"
                )));
            }
        }
    }
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn shared_http_client() -> Result<&'static reqwest::Client> {
    static HTTP_CLIENT: OnceLock<std::result::Result<reqwest::Client, String>> = OnceLock::new();

    match HTTP_CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))
    }) {
        Ok(client) => Ok(client),
        Err(message) => Err(Error::dispatch(message.clone())),
    }
}

/// The code of a 409 answer. Another status never has a meaning by its code, and
/// neither has an answer that does not have exactly one.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn conflict_code(status: reqwest::StatusCode, body: &str) -> Option<String> {
    (status == reqwest::StatusCode::CONFLICT)
        .then(|| ConflictAnswer::parse(body.as_bytes()))
        .flatten()
        .map(|answer| answer.code)
}

/// Whether a body has a code that [`conflict_code`] could not read.
#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn has_ambiguous_code(body: &str) -> bool {
    ConflictAnswer::parse(body.as_bytes()).is_none()
        && serde_json::from_str::<serde_json::Value>(body)
            .is_ok_and(|body| body.get("code").is_some())
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn is_concurrent_publish(status: reqwest::StatusCode, body: &str) -> bool {
    conflict_code(status, body).as_deref() == Some(crate::error::CONCURRENT_PUBLISH_CODE)
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn workspace_refusal(status: reqwest::StatusCode, body: &str) -> Option<WorkspaceRefusal> {
    WorkspaceRefusal::from_code(&conflict_code(status, body)?)
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn map_http_error(status: reqwest::StatusCode, body: &str) -> Error {
    if is_concurrent_publish(status, body) {
        return Error::ConcurrentPublish;
    }
    let message = extract_error_message(status, body);
    if let Some(refusal) = workspace_refusal(status, body) {
        return refusal.received(message);
    }

    match status.as_u16() {
        400 | 422 => Error::Core(arco_core::Error::InvalidInput(message)),
        404 => Error::Core(arco_core::Error::NotFound(message)),
        // Some conflicts are known by their text. This one says two things.
        409 if has_ambiguous_code(body) => Error::Core(arco_core::Error::PreconditionFailed {
            message: "the remote service answered 409 without a single code".into(),
        }),
        409 => Error::Core(arco_core::Error::PreconditionFailed { message }),
        401 | 403 => Error::dispatch(format!(
            "orchestration compaction authorization failed (status={status}): {message}"
        )),
        _ => Error::dispatch(format!(
            "orchestration compaction failed (status={status}): {message}"
        )),
    }
}

#[cfg(all(
    test,
    any(feature = "gcp", feature = "test-utils", feature = "http-client")
))]
mod tests {
    use super::*;

    /// Written out, so that a wrong entry in the table the client uses shows.
    #[test]
    fn a_refresh_code_counts_only_with_a_status_the_compactor_sends() {
        let sent: [(&str, &[u16]); 9] = [
            ("disabled", &[204]),
            ("already_selected", &[204]),
            ("published", &[204]),
            ("worker_pull", &[409]),
            ("load_failed", &[400, 404, 409, 500]),
            ("lock_contended", &[500]),
            ("lock_failed", &[404, 409, 500]),
            ("publish_unconfirmed", &[400, 404, 409, 500]),
            ("not_visible", &[500]),
        ];
        for (code, statuses) in sent {
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert(LEASE_EXPIRY_REFRESH_HEADER, code.parse().unwrap());
            for status in 100..600 {
                let expected = if statuses.contains(&status) {
                    code
                } else {
                    "unclassified"
                };
                assert_eq!(
                    lease_expiry_refresh_code(
                        reqwest::StatusCode::from_u16(status).unwrap(),
                        &headers
                    ),
                    expected,
                    "{code} with {status}"
                );
            }
        }
    }

    #[tokio::test]
    async fn fenced_empty_compaction_reaches_remote_compactor() {
        use axum::Json;

        let lock_path = crate::orchestration_compaction_lock_path();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/compact",
            axum::routing::post(
                |Json(request): Json<OrchestrationCompactRequest>| async move {
                    assert!(request.event_paths.is_empty());
                    assert_eq!(request.fencing_token, 7);
                    assert_eq!(
                        request.lock_path,
                        crate::orchestration_compaction_lock_path()
                    );
                    Json(OrchestrationCompactionResponse {
                        events_processed: 0,
                        delta_id: None,
                        manifest_id: "manifest".into(),
                        manifest_revision: "revision".into(),
                        pointer_version: "version".into(),
                        visibility_status: arco_core::VisibilityStatus::Visible,
                        repair_pending: false,
                        published: true,
                    })
                },
            ),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let response = publish_fenced_compaction(
            &format!("http://{address}"),
            &[],
            7,
            lock_path,
            None,
            &std::collections::BTreeSet::new(),
        )
        .await
        .expect("empty fenced compaction reaches remote service");

        assert_eq!(
            response.visibility_status,
            arco_core::VisibilityStatus::Visible
        );
        assert_eq!(response.manifest_id, "manifest");
        assert_eq!(response.manifest_revision, "revision");
        server.abort();
    }

    #[test]
    fn a_refused_workspace_keeps_its_type_and_other_conflicts_do_not_gain_it() {
        let map = |status: u16, code: &str| {
            // The three fields that `flow_conflict_response_with_code` writes.
            let body = serde_json::json!({
                "code": code,
                "message": "refused",
                "error": "refused",
            })
            .to_string();
            map_http_error(reqwest::StatusCode::from_u16(status).unwrap(), &body)
        };
        for refusal in WorkspaceRefusal::ALL {
            let error = map(409, refusal.code());
            assert_eq!(error.workspace_refusal(), Some(refusal), "{error:?}");
            assert_eq!(error.to_string(), "refused");
            for status in [400, 404, 500, 503] {
                let error = map(status, refusal.code());
                assert_eq!(error.workspace_refusal(), None, "{status}: {error:?}");
            }
        }
        assert!(matches!(
            map(409, "CONFLICT"),
            Error::Core(arco_core::Error::PreconditionFailed { .. })
        ));
    }

    /// A lenient parser keeps the last code, so each order would be trusted for
    /// another wrong reason: one is retried, the other is a permanent refusal. An
    /// array names no code at all.
    #[tokio::test]
    async fn an_answer_without_one_code_is_neither_retried_nor_a_refusal() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let race = crate::error::CONCURRENT_PUBLISH_CODE;
        let missing = "orchestration manifest pointer is missing; bootstrap refused";
        for refusal in WorkspaceRefusal::ALL {
            let code = refusal.code();
            let two = |first: &str, last: &str| {
                format!(r#"{{"code":"{first}","error":"{missing}","code":"{last}"}}"#)
            };
            for sent in [
                two(race, code),
                two(code, race),
                two(code, code),
                format!(r#"["{race}","race"]"#),
                format!(r#"["{code}","refused"]"#),
                format!(r#"["{code}","{missing}"]"#),
            ] {
                let body = sent.clone();
                let served = Arc::new(AtomicUsize::new(0));
                let seen = served.clone();
                let app = axum::Router::new().fallback(move || {
                    seen.fetch_add(1, Ordering::SeqCst);
                    let body = body.clone();
                    async move { (axum::http::StatusCode::CONFLICT, body) }
                });
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let error = publish_fenced_compaction(
                    &url,
                    &[],
                    7,
                    crate::orchestration_compaction_lock_path(),
                    None,
                    &std::collections::BTreeSet::new(),
                )
                .await
                .unwrap_err();
                server.abort();

                assert_eq!(served.load(Ordering::SeqCst), 1, "{sent}");
                assert_eq!(error.workspace_refusal_message(), None, "{error:?}");
                assert!(
                    matches!(
                        error,
                        Error::Core(arco_core::Error::PreconditionFailed { .. })
                    ),
                    "{error:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn lost_publish_race_is_retried_and_keeps_its_type() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Conflicts served before a success, the conflict code, and the
        // requests expected.
        for (conflicts, code, requests) in [
            (1, crate::error::CONCURRENT_PUBLISH_CODE, 2),
            (9, crate::error::CONCURRENT_PUBLISH_CODE, 3),
            (9, "CONFLICT", 1),
            (9, crate::error::PROTECTED_WORKSPACE_CODE, 1),
            (9, crate::error::WORKSPACE_REQUIRES_RECREATION_CODE, 1),
            (9, crate::error::PROTECTED_WORKSPACE_DAMAGED_CODE, 1),
        ] {
            let served = Arc::new(AtomicUsize::new(0));
            let seen = served.clone();
            let app = axum::Router::new().route(
                "/compact",
                axum::routing::post(move || {
                    let attempt = seen.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt < conflicts {
                            return (
                                axum::http::StatusCode::CONFLICT,
                                axum::Json(serde_json::json!({"code": code, "message": "lost"})),
                            );
                        }
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(
                                serde_json::to_value(OrchestrationCompactionResponse {
                                    events_processed: 0,
                                    delta_id: None,
                                    manifest_id: "manifest".into(),
                                    manifest_revision: "revision".into(),
                                    pointer_version: "version".into(),
                                    visibility_status: arco_core::VisibilityStatus::Visible,
                                    repair_pending: false,
                                    published: true,
                                })
                                .unwrap(),
                            ),
                        )
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

            let result = publish_fenced_compaction(
                &url,
                &[],
                7,
                crate::orchestration_compaction_lock_path(),
                None,
                &std::collections::BTreeSet::new(),
            )
            .await;
            server.abort();

            assert_eq!(served.load(Ordering::SeqCst), requests);
            if conflicts == 1 {
                result.unwrap();
            } else if code == crate::error::CONCURRENT_PUBLISH_CODE {
                assert!(matches!(result, Err(Error::ConcurrentPublish)));
            } else if let Some(refusal) = WorkspaceRefusal::from_code(code) {
                assert_eq!(result.unwrap_err().workspace_refusal(), Some(refusal));
            } else {
                assert!(matches!(
                    result,
                    Err(Error::Core(arco_core::Error::PreconditionFailed { .. }))
                ));
            }
        }
    }

    #[tokio::test]
    async fn refresh_uses_compactor_base_path_and_bearer_auth() {
        use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/compactor/compact/internal/refresh-fold-capability",
            axum::routing::post(|headers: HeaderMap| async move {
                assert_eq!(headers.get(AUTHORIZATION).unwrap(), "Bearer token");
                StatusCode::NO_CONTENT
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        refresh_remote_capability(
            &format!("http://bearer:token@{address}/compactor/compact/"),
            "refresh-fold-capability",
        )
        .await
        .expect("refresh preserves the base path and removes only the appended /compact");
        server.abort();
    }

    #[test]
    fn request_timeout_allows_cloud_run_compactions_over_three_seconds_but_fails_fast() {
        assert!(REQUEST_TIMEOUT > Duration::from_secs(3));
        assert!(REQUEST_TIMEOUT < Duration::from_secs(8));
    }
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn extract_error_message(status: reqwest::StatusCode, body: &str) -> String {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(body)
        && let Some(message) = value.get("error").and_then(serde_json::Value::as_str)
        && !message.trim().is_empty()
    {
        return message.trim().to_string();
    }

    let trimmed = body.trim();
    if trimmed.is_empty() {
        format!("remote service returned HTTP {status}")
    } else {
        trimmed.to_string()
    }
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn build_compactor_endpoint(url: &str) -> Result<(String, Option<String>)> {
    let parsed = reqwest::Url::parse(url)
        .map_err(|e| Error::configuration(format!("invalid orchestration compactor URL: {e}")))?;

    let bearer_token = bearer_token_from_url(&parsed);

    // Strip userinfo from the URL before sending the request to avoid:
    // 1) leaking credentials in logs / metrics
    // 2) implicit basic-auth headers from the HTTP client
    let mut sanitized = parsed;
    let _ = sanitized.set_username("");
    let _ = sanitized.set_password(None);

    let endpoint = format!("{}/compact", sanitized.as_str().trim_end_matches('/'));
    Ok((endpoint, bearer_token))
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn bearer_token_from_url(url: &reqwest::Url) -> Option<String> {
    let username = url.username();
    if username != "bearer" {
        return None;
    }
    url.password().map(str::to_string)
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
async fn build_auth_header(
    client: &reqwest::Client,
    endpoint: &str,
    bearer_token: Option<String>,
    metadata_timeout: Duration,
) -> Result<Option<String>> {
    if let Some(token) = bearer_token {
        return Ok(Some(format!("Bearer {token}")));
    }

    // Default to GCP ID-token auth when calling Cloud Run. This keeps internal
    // services private-by-default while allowing local/dev `http://127.0.0.1:*`
    // compactors to work without auth.
    if !is_cloud_run_endpoint(endpoint) {
        return Ok(None);
    }

    let audience = endpoint.trim_end_matches("/compact");
    let id_token = fetch_gcp_identity_token(client, audience, metadata_timeout).await?;
    Ok(Some(format!("Bearer {id_token}")))
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
fn is_cloud_run_endpoint(endpoint: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };

    if url.scheme() != "https" {
        return false;
    }

    let Some(host) = url.host_str() else {
        return false;
    };

    host.ends_with(".run.app") || host.ends_with(".a.run.app")
}

#[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
async fn fetch_gcp_identity_token(
    client: &reqwest::Client,
    audience: &str,
    timeout: Duration,
) -> Result<String> {
    // Works on Cloud Run, GCE, and GKE with metadata server enabled.
    let mut url = reqwest::Url::parse(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity",
    )
    .map_err(|e| Error::dispatch(format!("invalid metadata identity URL: {e}")))?;

    url.query_pairs_mut()
        .append_pair("audience", audience)
        .append_pair("format", "full");

    let response = client
        .get(url)
        .header("Metadata-Flavor", "Google")
        .timeout(timeout)
        .send()
        .await
        .map_err(|e| Error::dispatch(format!("metadata identity token request failed: {e}")))?;

    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(Error::dispatch(format!(
            "metadata identity token request failed (status={status}): {body}"
        )));
    }

    response
        .text()
        .await
        .map_err(|e| Error::dispatch(format!("metadata identity token read failed: {e}")))
}

#[cfg(not(any(feature = "gcp", feature = "test-utils", feature = "http-client")))]
/// Request orchestration compaction using caller-held fencing data.
///
/// # Errors
///
/// Always returns a configuration error unless the `gcp`, `test-utils`,
/// or `http-client`
/// feature is enabled.
pub async fn compact_orchestration_events_fenced(
    _url: &str,
    _event_paths: Vec<String>,
    _fencing_token: u64,
    _lock_path: &str,
    _request_id: Option<&str>,
) -> Result<OrchestrationCompactionResponse> {
    Err(Error::configuration(
        "orchestration compaction requires the 'gcp', 'test-utils', or 'http-client' feature",
    ))
}

#[cfg(not(any(feature = "gcp", feature = "test-utils", feature = "http-client")))]
pub(crate) async fn publish_fenced_compaction(
    _url: &str,
    _event_paths: &[String],
    _fencing_token: u64,
    _lock_path: &str,
    _request_id: Option<&str>,
    _required_fold_capabilities: &std::collections::BTreeSet<String>,
) -> Result<OrchestrationCompactionResponse> {
    Err(Error::configuration(
        "orchestration compaction requires the 'gcp', 'test-utils', or 'http-client' feature",
    ))
}
