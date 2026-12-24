//! Explicit Cloudflare R2 mode for the direct UC READ session proof.
//!
//! The provider and endpoint come only from the operator's target file. The UC
//! response is checked against that choice and never selects it.

use super::*;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use serde::Serialize;
use std::fs::File;
use tokio::sync::Mutex;

const USAGE: &str = "usage: catalog-direct-s3 run-r2 TARGET";
const REGION: &str = "auto";
const TOKEN_HEADER: &str = "x-amz-security-token";
// Longer than the 30-second HTTP timeout, so a response body started under a
// session also finishes under it.
const RENEW_BEFORE: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Provider {
    R2,
}

/// Jurisdictions listed at
/// <https://developers.cloudflare.com/r2/reference/data-location/#available-jurisdictions>.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Jurisdiction {
    Eu,
    Fedramp,
    Us,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    schema_version: u32,
    provider: Provider,
    account_id: String,
    #[serde(default)]
    jurisdiction: Option<Jurisdiction>,
    origin: String,
    authorization_expires_at: DateTime<Utc>,
    tenant: String,
    workspace: String,
    table_id: Uuid,
    url: String,
    expected_read: Expected,
}

#[derive(Debug, Clone)]
struct Scope {
    host: String,
    bucket: String,
    prefix: String,
}

impl Target {
    fn scope(&self) -> ProofResult<Scope> {
        if self.account_id.len() != 32 || !self.account_id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("invalid_r2_account");
        }
        let jurisdiction = match self.jurisdiction {
            None => "",
            Some(Jurisdiction::Eu) => ".eu",
            Some(Jurisdiction::Fedramp) => ".fedramp",
            Some(Jurisdiction::Us) => ".us",
        };
        let (bucket, prefix) = self
            .url
            .strip_prefix("s3://")
            .and_then(|url| url.split_once('/'))
            .ok_or("invalid_r2_url")?;
        let valid_bucket = (3..=63).contains(&bucket.len())
            && !bucket.starts_with('-')
            && !bucket.ends_with('-')
            && bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        let valid_prefix = prefix.strip_suffix('/').is_some_and(|directory| {
            directory.split('/').all(|segment| {
                !matches!(segment, "" | "." | "..")
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.=".contains(&b))
            })
        });
        if !valid_bucket || !valid_prefix {
            return Err("invalid_r2_url");
        }
        Ok(Scope {
            host: format!(
                "{}{jurisdiction}.r2.cloudflarestorage.com",
                self.account_id.to_ascii_lowercase()
            ),
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
        })
    }

    fn binding(&self) -> Binding {
        Binding {
            origin: self.origin.clone(),
            authorization_expires_at: self.authorization_expires_at,
            tenant: self.tenant.clone(),
            workspace: self.workspace.clone(),
            table_id: self.table_id,
            url: self.url.clone(),
            region: REGION.to_owned(),
        }
    }
}

fn parse_target(bytes: &[u8]) -> ProofResult<Target> {
    let target: Target = serde_json::from_slice(bytes).map_err(|_| "invalid_r2_target")?;
    if target.schema_version != 1 || target.expected_read.row_count == 0 {
        return Err("invalid_r2_target");
    }
    target.scope()?;
    read_endpoint(&target.origin)?;
    Ok(target)
}

pub(super) fn admit(args: &[OsString]) -> ProofResult<Target> {
    let [mode, path] = args else {
        return Err(USAGE);
    };
    if mode != "run-r2" {
        return Err(USAGE);
    }
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(INPUT_LIMIT as u64 + 1).read_to_end(&mut bytes))
        .map_err(|_| "r2_target_unavailable")?;
    if bytes.len() > INPUT_LIMIT {
        return Err("invalid_r2_target");
    }
    parse_target(&bytes)
}

/// Reads the unverified claims of an R2 session token, `base64("jwt/" + JWT)`:
/// <https://developers.cloudflare.com/r2/api/s3/temporary-credentials/>.
fn r2_claims(token: &str) -> Option<Value> {
    let decoded = String::from_utf8(STANDARD.decode(token).ok()?).ok()?;
    let mut parts = decoded.strip_prefix("jwt/")?.split('.');
    let (Some(header), Some(payload), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let object = |part: &str| {
        serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(part).ok()?)
            .ok()
            .filter(Value::is_object)
    };
    object(header)?;
    if URL_SAFE_NO_PAD.decode(signature).ok()?.is_empty() {
        return None;
    }
    object(payload)
}

pub(super) fn is_r2_token(token: &str) -> bool {
    r2_claims(token).is_some()
}

/// Refuses a session for another provider or target. Only `aud`, `bucket` and
/// `paths.prefixPaths` are compared. The signature is R2's to verify.
fn check_session(scope: &Scope, session: &Session) -> ProofResult<()> {
    let claims = r2_claims(&session.aws_temp_credentials.session_token)
        .ok_or("session_provider_mismatch")?;
    if claims["aud"] != scope.host
        || claims["bucket"] != scope.bucket
        || claims["paths"]["prefixPaths"] != json!([scope.prefix])
    {
        return Err("session_scope_mismatch");
    }
    Ok(())
}

struct Issued {
    credential: Arc<AwsCredential>,
    expires_at: DateTime<Utc>,
}

#[derive(Default)]
struct State {
    issued: Vec<Issued>,
    request_ids: Vec<String>,
    failure: Option<&'static str>,
}

/// Issues and renews sessions through the UC READ route. The first failed
/// issue is final: no later request can obtain a credential.
struct Sessions {
    uc: Client,
    bearer: String,
    binding: Binding,
    scope: Scope,
    renew_before: Duration,
    state: Mutex<State>,
}

impl std::fmt::Debug for Sessions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sessions").finish_non_exhaustive()
    }
}

impl Sessions {
    fn new(
        target: &Target,
        uc: Client,
        bearer: String,
        renew_before: Duration,
    ) -> ProofResult<Arc<Self>> {
        Ok(Arc::new(Self {
            uc,
            bearer,
            binding: target.binding(),
            scope: target.scope()?,
            renew_before,
            state: Mutex::default(),
        }))
    }

    async fn issue(&self, state: &mut State) -> ProofResult<()> {
        let request_id = Uuid::new_v4().to_string();
        let session = vend(&self.uc, &self.binding, &self.bearer, &request_id).await?;
        check_session(&self.scope, &session)?;
        let expires_at = DateTime::from_timestamp_millis(session.expiration_time)
            .filter(|expires_at| Utc::now() + self.renew_before < *expires_at)
            .ok_or("session_expiry_invalid")?;
        let creds = session.aws_temp_credentials;
        let token = Some(creds.session_token);
        if state.issued.iter().any(|old| old.credential.token == token) {
            return Err("session_not_renewed");
        }
        state.request_ids.push(request_id);
        state.issued.push(Issued {
            credential: Arc::new(AwsCredential {
                key_id: creds.access_key_id,
                secret_key: creds.secret_access_key,
                token,
            }),
            expires_at,
        });
        Ok(())
    }

    async fn current(&self) -> ProofResult<Arc<AwsCredential>> {
        let mut state = self.state.lock().await;
        if let Some(reason) = state.failure {
            return Err(reason);
        }
        let usable = state
            .issued
            .last()
            .is_some_and(|session| Utc::now() + self.renew_before < session.expires_at);
        if !usable && let Err(reason) = self.issue(&mut state).await {
            state.failure = Some(reason);
            return Err(reason);
        }
        state
            .issued
            .last()
            .map(|session| session.credential.clone())
            .ok_or("session_missing")
    }

    async fn expiry(&self, token: &str) -> Option<DateTime<Utc>> {
        let state = self.state.lock().await;
        state
            .issued
            .iter()
            .find(|session| session.credential.token.as_deref() == Some(token))
            .map(|session| {
                session
                    .expires_at
                    .min(self.binding.authorization_expires_at)
            })
    }
}

#[async_trait::async_trait]
impl CredentialProvider for Sessions {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        self.current()
            .await
            .map_err(|reason| object_store::Error::Generic {
                store: "R2",
                source: reason.into(),
            })
    }
}

/// Decodes one object key and refuses any spelling the S3 client never emits.
fn decode_key(raw: &str) -> Option<String> {
    if raw.starts_with('/') || raw.ends_with('/') || raw.contains('\\') {
        return None;
    }
    for (index, _) in raw.match_indices('%') {
        let hex = raw.get(index + 1..index + 3)?;
        let byte = u8::from_str_radix(hex, 16).ok()?;
        if hex != format!("{byte:02X}")
            || byte.is_ascii_alphanumeric()
            || b"-._~/\\".contains(&byte)
        {
            return None;
        }
    }
    // Path refuses empty and dot segments. Delta partition names can hold
    // literal percent text, so refuse dot segments hidden one level deeper too.
    let key = Path::from_url_path(raw).ok()?;
    Path::from_url_path(key.as_ref()).ok()?;
    Some(key.to_string())
}

#[derive(Debug, Clone)]
struct R2Transport {
    http: HttpClient,
    sessions: Arc<Sessions>,
    reads: Arc<Reads>,
}

impl HttpConnector for R2Transport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

impl R2Transport {
    fn classify(&self, request: &HttpRequest) -> Option<ReadKind> {
        let scope = &self.sessions.scope;
        let uri = request.uri();
        // Inspect the raw URI: URL parsing would resolve dot segments first.
        if uri.scheme_str() != Some("https")
            || uri.authority()?.as_str() != scope.host
            || request
                .headers()
                .get("host")
                .is_some_and(|host| host.as_bytes() != scope.host.as_bytes())
            || !matches!(*request.method(), Method::GET | Method::HEAD)
        {
            return None;
        }
        // The transport parses this URI again. `http` accepts literal backslashes,
        // which `url` treats as separators, so refuse any path it would rewrite.
        if Url::parse(&uri.to_string()).ok()?.path() != uri.path() {
            return None;
        }
        let log_prefix = format!("{}_delta_log/", scope.prefix);
        let path = uri.path().strip_prefix('/')?;
        if path == scope.bucket {
            return (request.method() == Method::GET && log_list(uri.query()?, &log_prefix))
                .then_some(ReadKind::LogList);
        }
        if uri.query().is_some() {
            return None;
        }
        let raw = path.strip_prefix(&scope.bucket)?.strip_prefix('/')?;
        let key = decode_key(raw)?;
        key.starts_with(&scope.prefix)
            .then(|| object_kind(request.method(), &key, &log_prefix))
    }
}

fn log_list(query: &str, log_prefix: &str) -> bool {
    let Ok(url) = Url::parse(&format!("https://query.invalid/?{query}")) else {
        return false;
    };
    let (mut list_type, mut prefix) = (0, 0);
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "list-type" if value == "2" => list_type += 1,
            "prefix" if value == log_prefix => prefix += 1,
            "start-after" | "continuation-token" | "delimiter" | "max-keys" => {}
            _ => return false,
        }
    }
    list_type == 1 && prefix == 1
}

#[async_trait::async_trait]
impl HttpService for R2Transport {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let kind = self
            .classify(&request)
            .ok_or_else(|| refused("s3_scope_rejected"))?;
        let token = request
            .headers()
            .get(TOKEN_HEADER)
            .and_then(|token| token.to_str().ok())
            .ok_or_else(|| refused("session_unknown"))?
            .to_owned();
        let expires_at = self
            .sessions
            .expiry(&token)
            .await
            .ok_or_else(|| refused("session_unknown"))?;
        let deadline = remaining(expires_at)?;
        execute(&self.http, &self.reads, deadline, kind, request).await
    }
}

fn store(
    sessions: Arc<Sessions>,
    http: HttpClient,
    reads: Arc<Reads>,
) -> ProofResult<Arc<dyn ObjectStore>> {
    let scope = sessions.scope.clone();
    // `new` reads no environment, and an explicit credential provider replaces
    // the default credential chain.
    let store = AmazonS3Builder::new()
        .with_endpoint(format!("https://{}", scope.host))
        .with_region(REGION)
        .with_bucket_name(scope.bucket)
        .with_virtual_hosted_style_request(false)
        .with_credentials(sessions.clone())
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .with_http_connector(R2Transport {
            http,
            sessions,
            reads,
        })
        .build()
        .map_err(|_| "r2_backend_failed")?;
    let prefix = Path::parse(scope.prefix).map_err(|_| "invalid_r2_url")?;
    Ok(Arc::new(PrefixStore::new(store, prefix)))
}

async fn read(target: &Target, sessions: Arc<Sessions>, http: HttpClient) -> ProofResult<Value> {
    sessions.current().await?;
    let reads = Arc::new(Reads::default());
    let store = store(sessions.clone(), http, reads.clone())?;
    let authorized = (target.authorization_expires_at - Utc::now())
        .to_std()
        .map_err(|_| "operator_authorization_expired")?;
    let expected = &target.expected_read;
    let outcome = tokio::time::timeout(authorized, query(store, expected, &reads))
        .await
        .map_err(|_| "operator_authorization_expired")?;
    let state = sessions.state.lock().await;
    if let Some(reason) = state.failure {
        return Err(reason);
    }
    outcome?;
    let completed_at = Utc::now();
    if completed_at >= target.authorization_expires_at {
        return Err("operator_authorization_expired");
    }
    if !reads.complete() {
        return Err("s3_read_evidence_missing");
    }
    Ok(json!({
        "schema_version": 1,
        "outcome": "operator_selected_direct_r2_read_passed",
        "provider": target.provider,
        "jurisdiction": target.jurisdiction,
        "region": REGION,
        "arco_authoritative_pin_gate": "unqualified",
        "version_source": "operator_target_fixture_expectation",
        "delta_version": expected.delta_version,
        "row_count": expected.row_count,
        "total_amount": expected.total_amount,
        "execution": {
            "transport": "direct_r2_s3_api",
            "credential_source": "uc_temporary_table_credentials_read",
            "delta_scan_exec": true,
            "s3_log_list": true,
            "s3_log_get": true,
            "s3_data_get_during_execution": true,
        },
        "provider_enforcement": "unproven",
        "limitations": "Scope refusals are client-side. The offline fixture does not prove provider-side enforcement.",
        "table_id": target.table_id,
        "credential_sessions": state.issued.len(),
        "request_ids": state.request_ids,
        "completed_at": completed_at,
    }))
}

pub(super) async fn run(target: Target) -> ProofResult<Value> {
    let sessions = Sessions::new(&target, client()?, read_token()?, RENEW_BEFORE)?;
    read(&target, sessions, HttpClient::new(client()?)).await
}

#[cfg(test)]
#[path = "direct_r2_tests.rs"]
mod tests;
