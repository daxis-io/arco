//! Post-run checkpoint for one opted-in Logfood hour.
//!
//! The checkpoint is written only after the Usage owner has published the
//! attempt (MODIFY token) and an independently SELECT-authorized receipt read
//! returns exactly the same receipt. The owner remains the only authority for
//! Delta publication; this module records completion and never retries a
//! publication on its own.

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

impl UsageCompletion {
    /// Opens a reconciler for one Workspace and one UTC hour.
    ///
    /// # Errors
    /// Returns a configuration error for an unscoped storage handle, an invalid
    /// hour or transform, an unsafe owner origin, or shared token files.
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

    /// Returns the number of newly checkpointed completions.
    ///
    /// # Errors
    /// Fails closed on any mismatch, owner failure, or checkpoint conflict.
    /// Nothing is checkpointed unless the owner receipt is confirmed through SELECT.
    pub async fn reconcile(&self, watermarks: &Watermarks, fold: &FoldState) -> Result<usize> {
        if watermarks.last_visible_event_id.is_none()
            || watermarks.last_visible_event_id != watermarks.last_committed_event_id
        {
            return Ok(0);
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

        let mut newly_checkpointed = 0;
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
            newly_checkpointed += usize::from(self.checkpoint(run, attempt).await?);
        }
        Ok(newly_checkpointed)
    }

    async fn checkpoint(&self, run: &RunRow, attempt: &str) -> Result<bool> {
        let path = checkpoint_path(&run.run_id);
        if self.storage.head_raw(&path).await?.is_some() {
            // An existing checkpoint must describe this exact run and hour. Anything else is a
            // conflicting completion and must not be silently accepted or overwritten.
            let saved: Receipt = serde_json::from_slice(&self.storage.get_raw(&path).await?)
                .map_err(|_| Error::storage("Usage completion checkpoint is corrupt"))?;
            if saved.run_id != run.run_id
                || saved.attempt_id != attempt
                || saved.hour_start_ms != self.config.hour_start_ms
            {
                return Err(Error::storage("Usage completion checkpoint mismatch"));
            }
            return Ok(false);
        }

        let digest = run
            .labels
            .get(ACCEPTED_PLAN_SHA256_LABEL)
            .ok_or_else(|| Error::dispatch("Usage completion has no accepted plan"))?;
        let plan = load_accepted_run_plan(&self.storage, &run.run_id, &run.plan_id, digest).await?;
        let input = plan
            .task_payloads
            .get(ASSET)
            .and_then(|asset| asset.pointer("/asset/execution/payload"))
            .ok_or_else(|| Error::dispatch("Usage completion has no accepted input"))?;
        let pin = self.validate_input(run, input)?;

        let publisher = read_token(&self.config.publisher_token_file).await?;
        let receipt: Receipt = owner_json(
            self.client
                .post(self.publish_url.clone())
                .bearer_auth(publisher.trim())
                .json(&serde_json::json!({"run_id": run.run_id, "attempt_id": attempt})),
        )
        .await?;
        if !receipt_binds_attempt(&receipt, self.config.hour_start_ms, &run.run_id, attempt) {
            return Err(Error::dispatch(
                "Usage receipt does not match the completed attempt",
            ));
        }
        // The receipt's source version must be the version of the sealed pin the accepted input
        // names. The owner's pin lookup returns the pin ID for that version, so a match proves
        // the version. A missing or unauthorized lookup fails closed.
        self.verify_source_pin(&pin, receipt.source_delta_version)
            .await?;

        let reader = read_token(&self.config.reader_token_file).await?;
        let confirmed: Receipt = owner_json(
            self.client
                .get(self.receipt_url.clone())
                .bearer_auth(reader.trim())
                .query(&[
                    ("hour_start_ms", receipt.hour_start_ms),
                    ("source_delta_version", receipt.source_delta_version),
                ]),
        )
        .await?;
        if confirmed != receipt {
            return Err(Error::dispatch("Usage receipt confirmation mismatch"));
        }

        let bytes = Bytes::from(
            serde_json::to_vec(&confirmed)
                .map_err(|_| Error::serialization("could not encode Usage receipt checkpoint"))?,
        );
        match self
            .storage
            .put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(true),
            WriteResult::PreconditionFailed { .. }
                if self.storage.get_raw(&path).await? == bytes =>
            {
                // A concurrent reconciler wrote the identical receipt first.
                Ok(false)
            }
            WriteResult::PreconditionFailed { .. } => {
                Err(Error::storage("Usage completion checkpoint mismatch"))
            }
        }
    }

    /// Confirms the owner's sealed pin for `version` is exactly `pin`.
    async fn verify_source_pin(&self, pin: &str, version: i64) -> Result<()> {
        let token = read_token(&self.config.source_reader_token_file).await?;
        let sealed: SourcePin = owner_json(
            self.client
                .post(self.pins_url.clone())
                .bearer_auth(token.trim())
                .json(&serde_json::json!({"publishedVersion": version})),
        )
        .await?;
        if sealed.pin_id != pin || sealed.published_version != version {
            return Err(Error::dispatch(
                "Usage source version does not match the sealed Event Stream pin",
            ));
        }
        Ok(())
    }

    /// Verifies the accepted input names the enrolled pin, hour, and approved transform.
    /// Returns the pin ID.
    fn validate_input(&self, run: &RunRow, input: &serde_json::Value) -> Result<String> {
        let pin = input
            .get("streamPinId")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::dispatch("Usage completion has no Event Stream pin"))?;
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
            return Err(Error::dispatch(
                "Usage completion does not match the enrolled hour, pin, and transform",
            ));
        }
        Ok(pin.to_string())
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
        && !receipt.table_id.is_empty()
        && !receipt.source_table_id.is_empty()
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

async fn read_token(path: &Path) -> Result<String> {
    tokio::fs::read_to_string(path)
        .await
        .map_err(|_| Error::configuration("could not read Usage publication credential"))
}

async fn owner_json<T: serde::de::DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    let response = request
        .send()
        .await
        .map_err(|_| Error::dispatch("Usage owner unavailable"))?;
    if !response.status().is_success() {
        return Err(Error::dispatch(format!(
            "Usage owner returned HTTP {}",
            response.status().as_u16()
        )));
    }
    response
        .json()
        .await
        .map_err(|_| Error::dispatch("Usage owner response unavailable"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // 500_000 whole UTC hours.
    const HOUR: i64 = 1_800_000_000_000;
    const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";

    fn config() -> UsageCompletionConfig {
        UsageCompletionConfig {
            owner_url: "http://127.0.0.1:8080".to_string(),
            publisher_token_file: PathBuf::from("/run/secrets/publisher"),
            reader_token_file: PathBuf::from("/run/secrets/reader"),
            source_reader_token_file: PathBuf::from("/run/secrets/source"),
            hour_start_ms: HOUR,
            transform_sha256: DIGEST.to_string(),
        }
    }

    fn receipt() -> Receipt {
        Receipt {
            table_id: "11111111-1111-7111-8111-111111111111".to_string(),
            table_version: 2,
            source_table_id: "22222222-2222-7222-8222-222222222222".to_string(),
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
    fn receipt_rejects_unknown_fields() {
        let body = serde_json::json!({
            "table_id": "t", "table_version": 1, "source_table_id": "s",
            "source_delta_version": 0, "hour_start_ms": HOUR,
            "run_id": "r", "attempt_id": "a", "extra": true
        });
        assert!(serde_json::from_value::<Receipt>(body).is_err());
    }
}
