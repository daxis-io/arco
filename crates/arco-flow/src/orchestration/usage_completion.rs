//! Post-run checkpoint for one opted-in Logfood hour.
//!
//! The checkpoint is written only after the Usage owner has published the
//! attempt (MODIFY token) and an independently SELECT-authorized receipt read
//! returns exactly the same receipt. The owner remains the only authority for
//! Delta publication; this module records completion and never retries a
//! publication on its own.
//!
//! A tick is split into two failure classes. A candidate failure concerns one
//! run (a malformed key or pin, a receipt for another table, a mismatched
//! checkpoint) and is recorded while later candidates still run. A tick failure
//! (credentials, owner availability or authorization, storage) stops the tick
//! and is reported with the progress already committed.

use std::path::{Path, PathBuf};
use std::time::Duration;

use arco_core::ScopedStorage;
use arco_core::storage::{WritePrecondition, WriteResult};
use bytes::Bytes;
use reqwest::{Client, RequestBuilder, Url, redirect::Policy};
use serde::{Deserialize, Serialize};

use super::accepted_plan::{ACCEPTED_PLAN_SHA256_LABEL, load_accepted_run_plan};
use super::compactor::FoldState;
use super::compactor::fold::{RunRow, RunState, TaskState};
use super::compactor::manifest::Watermarks;
use super::events::OutputVisibilityState;
use crate::error::{Error, Result};

const ASSET: &str = "analytics.surface_usage_hourly";
const HOURLY: &str = "/api/v1/usage/hourly";
const RECEIPT: &str = "/api/v1/usage/hourly/receipt";
/// Approved Logfood source stream. Must match `arco_uc::event_streams::LOGFOOD_STREAM`.
const SOURCE_STREAM: &str = "query-activity";
const HOUR_MS: i64 = 3_600_000;
const MAX_HOUR_START_MS: i64 = 281_474_976_710_655;

/// Operator configuration of the Usage publication for one Workspace and hour.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageCompletionConfig {
    /// Origin of the Arco API. HTTP is accepted only on loopback.
    pub owner_url: String,
    /// File holding the scoped Usage MODIFY token.
    pub publisher_token_file: PathBuf,
    /// File holding the scoped Usage SELECT token.
    pub reader_token_file: PathBuf,
    /// File holding a SELECT token for the approved Activity source stream.
    /// Used only to look up the sealed pin that the accepted input names.
    pub source_reader_token_file: PathBuf,
    /// Usage output table bound to this Workspace, as a canonical lowercase UUID.
    /// Every receipt must name it.
    pub usage_table_id: String,
    /// Activity source table bound to the Logfood stream, as a canonical lowercase UUID.
    /// Every receipt must name it.
    pub source_table_id: String,
    /// Approved UTC hour in milliseconds since the epoch.
    pub hour_start_ms: i64,
    /// Approved transform digest (lowercase SHA-256 hex) that the accepted input must name.
    pub transform_sha256: String,
}

/// Reconciles checkpoints after Flow has succeeded.
#[derive(Clone)]
pub struct UsageCompletion {
    storage: ScopedStorage,
    config: UsageCompletionConfig,
    client: Client,
    publish_url: Url,
    receipt_url: Url,
    pins_url: Url,
    run_key_prefix: String,
}

/// Sealed pin identity returned by the owner's SELECT-gated pin lookup.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SourcePin {
    pin_id: String,
    published_version: i64,
}

/// Owner receipt. Mirrors `UsageReceipt` in the Usage owner and rejects any extra field.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    table_id: String,
    table_version: i64,
    source_table_id: String,
    source_delta_version: i64,
    hour_start_ms: i64,
    run_id: String,
    attempt_id: String,
}

/// Result of one reconcile tick. Progress is always reported, including before a halt.
#[derive(Debug, Default)]
pub struct UsageReconcileReport {
    /// Completions newly committed by this tick.
    pub newly_checkpointed: usize,
    /// Candidate runs rejected for their own reasons. The tick continued past each one.
    pub rejected: Vec<CandidateRejection>,
    /// Tick-wide failure that stopped the tick. Nothing after it was attempted.
    pub halt: Option<Error>,
}

/// One candidate run that was not checkpointed, with a reason that carries no secrets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateRejection {
    /// Flow run that was rejected.
    pub run_id: String,
    /// Stable reason for the rejection.
    pub reason: String,
}

/// Failure of one checkpoint attempt, classified by blast radius.
#[derive(Debug)]
enum CheckpointFailure {
    /// Only this run is invalid. Other candidates may still complete.
    Candidate(String),
    /// The tick cannot make safe progress.
    Global(Error),
}

impl From<Error> for CheckpointFailure {
    fn from(error: Error) -> Self {
        Self::Global(error)
    }
}

impl From<arco_core::Error> for CheckpointFailure {
    fn from(error: arco_core::Error) -> Self {
        Self::Global(Error::from(error))
    }
}

fn candidate(reason: &str) -> CheckpointFailure {
    CheckpointFailure::Candidate(reason.to_string())
}

/// Credential values loaded for one tick. Values are never formatted or logged.
struct Credentials {
    publisher: String,
    reader: String,
    source_reader: String,
}

impl Credentials {
    /// Rejects any two credentials that are equal after normalization.
    fn distinct(publisher: String, reader: String, source_reader: String) -> Result<Self> {
        if publisher == reader || publisher == source_reader || reader == source_reader {
            return Err(Error::configuration(
                "Usage publication credentials must be distinct",
            ));
        }
        Ok(Self {
            publisher,
            reader,
            source_reader,
        })
    }
}

impl UsageCompletion {
    /// Opens a reconciler for one Workspace and one UTC hour.
    ///
    /// # Errors
    /// Returns a configuration error for an unscoped storage handle, an invalid
    /// hour, transform, or table identity, an unsafe owner origin, or shared token files.
    pub fn new(storage: ScopedStorage, config: UsageCompletionConfig) -> Result<Self> {
        if storage.scope().workspace_id().is_none() {
            return Err(Error::configuration("invalid Flow Usage publication scope"));
        }
        validate_config(&config)?;
        let mut publish_url = validate_owner_origin(&config.owner_url)?;
        publish_url.set_path(HOURLY);
        let mut receipt_url = publish_url.clone();
        receipt_url.set_path(RECEIPT);
        let mut pins_url = publish_url.clone();
        pins_url.set_path(&format!("/api/v1/event-streams/{SOURCE_STREAM}/pins"));
        let client = Client::builder()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| Error::configuration("could not initialize Usage owner client"))?;
        let run_key_prefix = format!("logfood:{}:", config.hour_start_ms);
        Ok(Self {
            storage,
            config,
            client,
            publish_url,
            receipt_url,
            pins_url,
            run_key_prefix,
        })
    }

    /// Runs one reconcile tick. Nothing is checkpointed unless the owner receipt is confirmed
    /// through SELECT and names the configured Usage and Activity tables.
    pub async fn reconcile(
        &self,
        watermarks: &Watermarks,
        fold: &FoldState,
    ) -> UsageReconcileReport {
        let mut report = UsageReconcileReport::default();
        // Credential separation is checked before any network effect, on every tick.
        let credentials = match self.load_credentials().await {
            Ok(credentials) => credentials,
            Err(error) => {
                report.halt = Some(error);
                return report;
            }
        };
        if watermarks.last_visible_event_id.is_none()
            || watermarks.last_visible_event_id != watermarks.last_committed_event_id
        {
            return report;
        }
        // shortcut: scans the loaded projection for the one enrolled hour.
        // Index pending completions before enabling scheduled hours.
        let mut runs = fold
            .runs
            .values()
            .filter(|run| {
                run.state == RunState::Succeeded
                    && run.tasks_total == 1
                    && run
                        .run_key
                        .as_ref()
                        .is_some_and(|key| key.starts_with(&self.run_key_prefix))
            })
            .collect::<Vec<_>>();
        runs.sort_unstable_by(|left, right| left.run_id.cmp(&right.run_id));

        for run in runs {
            let Some(task) = fold.tasks.get(&(run.run_id.clone(), ASSET.to_string())) else {
                continue;
            };
            let Some(attempt) = task.attempt_id.as_deref().filter(|_| {
                task.state == TaskState::Succeeded
                    && task.output_visibility_state == Some(OutputVisibilityState::Visible)
                    && task
                        .publication
                        .as_ref()
                        .is_some_and(|p| p.owner_evidence.is_some())
            }) else {
                continue;
            };
            let outcome = self.checkpoint(&credentials, run, attempt).await;
            if !record(&mut report, &run.run_id, outcome) {
                break;
            }
        }
        report
    }

    async fn load_credentials(&self) -> Result<Credentials> {
        Credentials::distinct(
            read_token(&self.config.publisher_token_file).await?,
            read_token(&self.config.reader_token_file).await?,
            read_token(&self.config.source_reader_token_file).await?,
        )
    }

    async fn checkpoint(
        &self,
        credentials: &Credentials,
        run: &RunRow,
        attempt: &str,
    ) -> std::result::Result<bool, CheckpointFailure> {
        let path = checkpoint_path(&run.run_id);
        if self.storage.head_raw(&path).await?.is_some() {
            // An existing checkpoint must describe this exact run, attempt, hour, and tables.
            // Checking it needs no network, so a valid restart never republishes.
            let saved: Receipt = serde_json::from_slice(&self.storage.get_raw(&path).await?)
                .map_err(|_| candidate("Usage completion checkpoint is corrupt"))?;
            if !self.receipt_matches_run(&saved, run, attempt) {
                return Err(candidate("Usage completion checkpoint mismatch"));
            }
            return Ok(false);
        }

        let digest = run
            .labels
            .get(ACCEPTED_PLAN_SHA256_LABEL)
            .ok_or_else(|| candidate("Usage completion has no accepted plan"))?;
        let plan = load_accepted_run_plan(&self.storage, &run.run_id, &run.plan_id, digest)
            .await
            .map_err(|_| candidate("Usage completion accepted plan is unavailable"))?;
        let input = plan
            .task_payloads
            .get(ASSET)
            .and_then(|asset| asset.pointer("/asset/execution/payload"))
            .ok_or_else(|| candidate("Usage completion has no accepted input"))?;
        let pin = self.validate_input(run, input).map_err(candidate)?;

        let receipt: Receipt = owner_json(
            self.client
                .post(self.publish_url.clone())
                .bearer_auth(&credentials.publisher)
                .json(&serde_json::json!({"run_id": run.run_id, "attempt_id": attempt})),
        )
        .await?;
        if !self.receipt_matches_run(&receipt, run, attempt) {
            return Err(candidate(
                "Usage receipt does not match the completed attempt",
            ));
        }
        // The receipt's source version must be the version of the sealed pin the accepted input
        // names. The owner's pin lookup returns the pin ID for that version, so a match proves
        // the version. A missing or unauthorized lookup fails closed.
        self.verify_source_pin(credentials, &pin, receipt.source_delta_version)
            .await?;

        let confirmed: Receipt = owner_json(
            self.client
                .get(self.receipt_url.clone())
                .bearer_auth(&credentials.reader)
                .query(&[
                    ("hour_start_ms", receipt.hour_start_ms),
                    ("source_delta_version", receipt.source_delta_version),
                ]),
        )
        .await?;
        if confirmed != receipt {
            return Err(candidate("Usage receipt confirmation mismatch"));
        }
        self.write_checkpoint(&path, &confirmed).await
    }

    async fn write_checkpoint(
        &self,
        path: &str,
        confirmed: &Receipt,
    ) -> std::result::Result<bool, CheckpointFailure> {
        let bytes = Bytes::from(
            serde_json::to_vec(confirmed)
                .map_err(|_| Error::serialization("could not encode Usage receipt checkpoint"))?,
        );
        match self
            .storage
            .put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(true),
            WriteResult::PreconditionFailed { .. }
                if self.storage.get_raw(path).await? == bytes =>
            {
                // A concurrent reconciler wrote the identical receipt first.
                Ok(false)
            }
            WriteResult::PreconditionFailed { .. } => {
                Err(candidate("Usage completion checkpoint mismatch"))
            }
        }
    }

    /// True when a receipt names this run, attempt, hour, and the configured Usage and Activity
    /// tables. Used for both a fresh owner receipt and an existing checkpoint.
    fn receipt_matches_run(&self, receipt: &Receipt, run: &RunRow, attempt: &str) -> bool {
        receipt_binds_attempt(receipt, self.config.hour_start_ms, &run.run_id, attempt)
            && receipt_binds_tables(
                receipt,
                &self.config.usage_table_id,
                &self.config.source_table_id,
            )
    }

    /// Confirms the owner's sealed pin for `version` is exactly `pin`.
    ///
    /// Table identity is bound by the owner, not by this client. A pin ID is a digest over the
    /// Activity binding (table, Workspace, stream, schema) and root URI, and it is stored and
    /// loaded only under the caller's Workspace (`routes/event_streams/pins.rs`). The owner
    /// publish that wrote the receipt validated the same pin against the Workspace's single
    /// resolved source and recorded that table as `source_table_id` (`routes/usage.rs`
    /// `verify_input`). A pin that resolves here with a matching receipt therefore names the
    /// same source table. `receipt_binds_tables` checks the configured table against the receipt
    /// as an operator-config guard. The cross-source negative control is
    /// `production_usage_pin_from_another_source_table_never_publishes`.
    async fn verify_source_pin(
        &self,
        credentials: &Credentials,
        pin: &str,
        version: i64,
    ) -> std::result::Result<(), CheckpointFailure> {
        let sealed: SourcePin = owner_json(
            self.client
                .post(self.pins_url.clone())
                .bearer_auth(&credentials.source_reader)
                .json(&serde_json::json!({"publishedVersion": version})),
        )
        .await?;
        if sealed.pin_id != pin || sealed.published_version != version {
            return Err(candidate(
                "Usage source version does not match the sealed Event Stream pin",
            ));
        }
        Ok(())
    }

    /// Verifies the accepted input names the enrolled pin, hour, and approved transform.
    /// Returns the pin ID.
    fn validate_input(
        &self,
        run: &RunRow,
        input: &serde_json::Value,
    ) -> std::result::Result<String, &'static str> {
        let pin = input
            .get("streamPinId")
            .and_then(serde_json::Value::as_str)
            .ok_or("Usage completion has no Event Stream pin")?;
        if !is_sha256_hex(pin)
            || input.get("hourStartMs").and_then(serde_json::Value::as_i64)
                != Some(self.config.hour_start_ms)
            || input
                .get("transformSha256")
                .and_then(serde_json::Value::as_str)
                != Some(self.config.transform_sha256.as_str())
            || run
                .run_key
                .as_deref()
                .and_then(|key| key.strip_prefix(&self.run_key_prefix))
                != Some(pin)
        {
            return Err("Usage completion does not match the enrolled hour, pin, and transform");
        }
        Ok(pin.to_string())
    }
}

/// Applies one candidate outcome to the report. Returns `false` when the tick must stop.
fn record(
    report: &mut UsageReconcileReport,
    run_id: &str,
    outcome: std::result::Result<bool, CheckpointFailure>,
) -> bool {
    match outcome {
        Ok(true) => {
            report.newly_checkpointed += 1;
            true
        }
        Ok(false) => true,
        Err(CheckpointFailure::Candidate(reason)) => {
            report.rejected.push(CandidateRejection {
                run_id: run_id.to_string(),
                reason,
            });
            true
        }
        Err(CheckpointFailure::Global(error)) => {
            report.halt = Some(error);
            false
        }
    }
}

/// True when an owner receipt names exactly this run, attempt, and hour with usable versions.
fn receipt_binds_attempt(
    receipt: &Receipt,
    hour_start_ms: i64,
    run_id: &str,
    attempt: &str,
) -> bool {
    receipt.run_id == run_id
        && receipt.attempt_id == attempt
        && receipt.hour_start_ms == hour_start_ms
        && receipt.table_version > 0
        && receipt.source_delta_version >= 0
}

/// True when an owner receipt names exactly the configured Usage and Activity tables.
/// Both sides are canonical lowercase UUIDs, so string equality is identity.
fn receipt_binds_tables(receipt: &Receipt, usage_table: &str, source_table: &str) -> bool {
    receipt.table_id == usage_table && receipt.source_table_id == source_table
}

/// True for the canonical lowercase hyphenated form the owner serializes, excluding nil.
fn is_canonical_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
        && value != "00000000-0000-0000-0000-000000000000"
}

fn checkpoint_path(run_id: &str) -> String {
    format!("flow/usage-completions/{run_id}.json")
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

/// Validates operator configuration without touching storage or the network.
fn validate_config(config: &UsageCompletionConfig) -> Result<()> {
    if !(0..=MAX_HOUR_START_MS).contains(&config.hour_start_ms)
        || config.hour_start_ms % HOUR_MS != 0
        || !is_canonical_uuid(&config.usage_table_id)
        || !is_canonical_uuid(&config.source_table_id)
        || config.usage_table_id == config.source_table_id
        || config.publisher_token_file.as_os_str().is_empty()
        || config.reader_token_file.as_os_str().is_empty()
        || config.source_reader_token_file.as_os_str().is_empty()
        || config.publisher_token_file == config.reader_token_file
        || config.publisher_token_file == config.source_reader_token_file
        || config.reader_token_file == config.source_reader_token_file
        || !is_sha256_hex(&config.transform_sha256)
    {
        return Err(Error::configuration("invalid Flow Usage publication scope"));
    }
    Ok(())
}

/// Validates the owner origin. HTTPS is required except for loopback HTTP.
fn validate_owner_origin(owner_url: &str) -> Result<Url> {
    let url = Url::parse(owner_url).map_err(|_| Error::configuration("invalid Usage owner URL"))?;
    let loopback = matches!(url.host_str(), Some("127.0.0.1" | "[::1]"));
    let protected = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    if !protected
        || url.path() != "/"
        || url.fragment().is_some()
        || url.query().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(Error::configuration("invalid Usage owner origin"));
    }
    Ok(url)
}

/// Trims a loaded credential and rejects an empty one. Errors never include the value.
fn normalize_token(raw: &str) -> Result<String> {
    let token = raw.trim();
    if token.is_empty() {
        return Err(Error::configuration(
            "Usage publication credential is empty",
        ));
    }
    Ok(token.to_string())
}

async fn read_token(path: &Path) -> Result<String> {
    let raw = tokio::fs::read_to_string(path)
        .await
        .map_err(|_| Error::configuration("could not read Usage publication credential"))?;
    normalize_token(&raw)
}

async fn owner_json<T: serde::de::DeserializeOwned>(
    request: RequestBuilder,
) -> std::result::Result<T, CheckpointFailure> {
    let response = request
        .send()
        .await
        .map_err(|_| CheckpointFailure::Global(Error::dispatch("Usage owner unavailable")))?;
    let status = response.status().as_u16();
    if (200..300).contains(&status) {
        // A body that cannot be read is an owner outage. A body that does not decode concerns
        // only this run.
        return response.json().await.map_err(|error| {
            if error.is_decode() {
                candidate("Usage owner response is malformed")
            } else {
                CheckpointFailure::Global(Error::dispatch("Usage owner response unavailable"))
            }
        });
    }
    // Credential denial, rate limits, and owner outages affect every candidate, so they halt
    // the tick. Other responses concern this run only.
    if matches!(status, 401 | 403 | 408 | 429) || status >= 500 {
        return Err(CheckpointFailure::Global(Error::dispatch(format!(
            "Usage owner returned HTTP {status}"
        ))));
    }
    Err(candidate(&format!("Usage owner returned HTTP {status}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    // 500_000 whole UTC hours.
    const HOUR: i64 = 1_800_000_000_000;
    const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";
    // Hex letters are required so the uppercase rejection case is a real change of value.
    const USAGE_TABLE: &str = "0000000a-0000-7000-8000-00000000000b";
    const SOURCE_TABLE: &str = "0000000c-0000-7000-8000-00000000000d";
    const OTHER_TABLE: &str = "0000000e-0000-7000-8000-00000000000f";

    fn config() -> UsageCompletionConfig {
        UsageCompletionConfig {
            owner_url: "http://127.0.0.1:8080".to_string(),
            publisher_token_file: PathBuf::from("/run/secrets/publisher"),
            reader_token_file: PathBuf::from("/run/secrets/reader"),
            source_reader_token_file: PathBuf::from("/run/secrets/source"),
            usage_table_id: USAGE_TABLE.to_string(),
            source_table_id: SOURCE_TABLE.to_string(),
            hour_start_ms: HOUR,
            transform_sha256: DIGEST.to_string(),
        }
    }

    fn receipt() -> Receipt {
        Receipt {
            table_id: USAGE_TABLE.to_string(),
            table_version: 2,
            source_table_id: SOURCE_TABLE.to_string(),
            source_delta_version: 7,
            hour_start_ms: HOUR,
            run_id: "run-1".to_string(),
            attempt_id: "attempt-1".to_string(),
        }
    }

    #[test]
    fn config_rejects_unaligned_hour_shared_tokens_and_bad_transform() {
        assert!(validate_config(&config()).is_ok());
        let mut bad = config();
        bad.hour_start_ms = HOUR + 1;
        assert!(validate_config(&bad).is_err());
        let mut shared = config();
        shared.reader_token_file = shared.publisher_token_file.clone();
        assert!(validate_config(&shared).is_err());
        let mut source_shared = config();
        source_shared.source_reader_token_file = source_shared.reader_token_file.clone();
        assert!(validate_config(&source_shared).is_err());
        let mut transform = config();
        transform.transform_sha256 = "A".repeat(64);
        assert!(validate_config(&transform).is_err());
    }

    #[test]
    fn config_rejects_nil_uppercase_or_identical_tables() {
        let mut nil = config();
        nil.usage_table_id = "00000000-0000-0000-0000-000000000000".to_string();
        assert!(validate_config(&nil).is_err());
        let mut upper = config();
        upper.source_table_id = SOURCE_TABLE.to_uppercase();
        assert!(validate_config(&upper).is_err());
        let mut same = config();
        same.source_table_id = USAGE_TABLE.to_string();
        assert!(validate_config(&same).is_err());
    }

    #[test]
    fn owner_origin_allows_https_and_loopback_http_only() {
        assert!(validate_owner_origin("https://arco.example").is_ok());
        assert!(validate_owner_origin("http://127.0.0.1:8080").is_ok());
        assert!(validate_owner_origin("http://arco.example").is_err());
        assert!(validate_owner_origin("https://user:pw@arco.example").is_err());
        assert!(validate_owner_origin("https://arco.example/path").is_err());
        assert!(validate_owner_origin("https://arco.example/?q=1").is_err());
    }

    #[test]
    fn receipt_is_bound_to_run_attempt_hour_and_versions() {
        let good = receipt();
        assert!(receipt_binds_attempt(&good, HOUR, "run-1", "attempt-1"));
        assert!(!receipt_binds_attempt(&good, HOUR, "run-1", "attempt-2"));
        assert!(!receipt_binds_attempt(&good, HOUR, "run-2", "attempt-1"));
        assert!(!receipt_binds_attempt(
            &good,
            HOUR + HOUR_MS,
            "run-1",
            "attempt-1"
        ));
        let mut zero_version = good.clone();
        zero_version.table_version = 0;
        assert!(!receipt_binds_attempt(
            &zero_version,
            HOUR,
            "run-1",
            "attempt-1"
        ));
        let mut negative_source = good;
        negative_source.source_delta_version = -1;
        assert!(!receipt_binds_attempt(
            &negative_source,
            HOUR,
            "run-1",
            "attempt-1"
        ));
    }

    #[test]
    fn receipt_must_name_the_configured_tables() {
        let good = receipt();
        assert!(receipt_binds_tables(&good, USAGE_TABLE, SOURCE_TABLE));
        // A receipt for another Activity table at the same version is rejected even when the
        // sealed pin names the configured table's version.
        let mut other_source = good.clone();
        other_source.source_table_id = OTHER_TABLE.to_string();
        assert!(!receipt_binds_tables(
            &other_source,
            USAGE_TABLE,
            SOURCE_TABLE
        ));
        let mut other_usage = good.clone();
        other_usage.table_id = OTHER_TABLE.to_string();
        assert!(!receipt_binds_tables(
            &other_usage,
            USAGE_TABLE,
            SOURCE_TABLE
        ));
        // Non-canonical identities are not equal to the configured tables.
        let mut malformed = good;
        malformed.source_table_id = SOURCE_TABLE.to_uppercase();
        assert!(!receipt_binds_tables(&malformed, USAGE_TABLE, SOURCE_TABLE));
        assert!(is_canonical_uuid(SOURCE_TABLE));
        assert!(!is_canonical_uuid("not-a-uuid"));
    }

    #[test]
    fn receipt_rejects_unknown_fields() {
        let body = serde_json::json!({
            "table_id": "t", "table_version": 1, "source_table_id": "s",
            "source_delta_version": 0, "hour_start_ms": HOUR,
            "run_id": "r", "attempt_id": "a", "extra": true
        });
        assert!(serde_json::from_value::<Receipt>(body).is_err());
    }

    #[test]
    fn credentials_must_be_distinct_after_normalization() {
        // A trailing newline is the same credential after normalization.
        let same = normalize_token("shared-token\n").unwrap();
        assert_eq!(normalize_token("shared-token").unwrap(), same);
        assert!(
            Credentials::distinct(same.clone(), same, "other".to_string()).is_err(),
            "publisher and reader duplicates must fail closed"
        );
        assert!(Credentials::distinct("a".into(), "b".into(), "a".into()).is_err());
        assert!(Credentials::distinct("a".into(), "a".into(), "b".into()).is_err());
        assert!(Credentials::distinct("a".into(), "b".into(), "c".into()).is_ok());
    }

    #[test]
    fn empty_credentials_are_rejected_without_echoing_values() {
        let error = normalize_token("  \n").unwrap_err().to_string();
        assert!(!error.contains("  "));
        assert!(error.contains("empty"));
    }

    #[test]
    fn candidate_rejections_do_not_stop_later_candidates() {
        let mut report = UsageReconcileReport::default();
        // An earlier candidate with a bogus key or pin is recorded and the tick continues.
        assert!(record(
            &mut report,
            "run-a",
            Err(candidate(
                "Usage completion does not match the enrolled hour, pin, and transform"
            )),
        ));
        // A later eligible candidate completes.
        assert!(record(&mut report, "run-b", Ok(true)));
        assert!(record(&mut report, "run-c", Ok(false)));
        assert_eq!(report.newly_checkpointed, 1);
        assert_eq!(report.rejected.len(), 1);
        assert_eq!(report.rejected[0].run_id, "run-a");
        assert!(report.halt.is_none());
    }

    #[test]
    fn tick_failures_halt_and_keep_reported_progress() {
        let mut report = UsageReconcileReport::default();
        assert!(record(&mut report, "run-a", Ok(true)));
        let stopped = !record(
            &mut report,
            "run-b",
            Err(CheckpointFailure::Global(Error::dispatch(
                "Usage owner unavailable",
            ))),
        );
        assert!(stopped);
        assert_eq!(report.newly_checkpointed, 1);
        assert!(report.halt.is_some());
    }
}
