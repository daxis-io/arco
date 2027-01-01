//! Shared request/response types for orchestration compaction RPCs.

use serde::{Deserialize, Serialize};

use crate::sync_compact::VisibilityStatus;

/// Request for orchestration compaction over explicit event paths.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OrchestrationCompactRequest {
    /// Explicit event file paths to process.
    pub event_paths: Vec<String>,

    /// Fencing token from the orchestration compaction lock.
    pub fencing_token: u64,

    /// Canonical lock path held by the caller.
    pub lock_path: String,

    /// Optional request identifier for tracing and idempotency diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,

    /// Fold capabilities the events depend on, sorted.
    ///
    /// Omitted when empty. Compactors released before this field reject any
    /// request that carries it as an unknown field, so work that depends on a
    /// fold capability is never folded by a compactor that predates it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_fold_capabilities: Vec<String>,
}

/// Request for the explicitly non-equivalent ledger salvage operation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OrchestrationSalvageRebuildRequest {
    /// Path to the stored ledger-path manifest JSON.
    pub salvage_manifest_path: String,

    /// Fencing token from the orchestration compaction lock.
    pub fencing_token: u64,

    /// Canonical lock path held by the caller.
    pub lock_path: String,

    /// Optional request identifier for tracing and idempotency diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// Request to install one externally retained exact-recovery cut.
///
/// The digest comes from a trusted recovery inventory, rather than from the
/// object selected for import.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OrchestrationRestoreCutRequest {
    /// Path to the immutable retained-cut object.
    pub retained_cut_path: String,

    /// SHA-256 digest of the retained-cut bytes, prefixed with `sha256:`.
    pub retained_cut_sha256: String,

    /// Version of the destination pointer expected before installation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_destination_pointer_version: Option<String>,

    /// Fencing token from the orchestration compaction lock.
    pub fencing_token: u64,

    /// Canonical lock path held by the caller.
    pub lock_path: String,

    /// Optional request identifier for tracing and idempotency diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// Response from orchestration compaction/rebuild requests.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrchestrationCompactionResponse {
    /// Number of events processed.
    pub events_processed: u32,

    /// Delta identifier when a new delta was written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_id: Option<String>,

    /// Visible immutable manifest identifier.
    #[serde(default)]
    pub manifest_id: String,

    /// New manifest revision identifier.
    pub manifest_revision: String,

    /// Pointer object version returned by the visible CAS publish.
    #[serde(default)]
    pub pointer_version: String,

    /// Visibility outcome of this compaction request.
    pub visibility_status: VisibilityStatus,

    /// Whether post-commit repair is still pending.
    #[serde(default)]
    pub repair_pending: bool,

    /// Whether this request's event batch is visible through a manifest that the request
    /// published, or a twin with the same batch and fence did, and the epoch of that
    /// manifest equals the request's fencing token.
    ///
    /// False if nothing changed, if the manifest did not become visible, if it kept a
    /// higher epoch, or if the answer describes an earlier publication. Compactors that
    /// predate this field leave it out, which reads as false.
    #[serde(default)]
    pub published: bool,
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::OrchestrationCompactRequest;

    /// The compaction request exactly as compactors released before
    /// `required_fold_capabilities` existed deserialize it.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct DeployedCompactRequest {
        event_paths: Vec<String>,
        fencing_token: u64,
        lock_path: String,
        #[serde(default)]
        request_id: Option<String>,
    }

    fn request(required_fold_capabilities: Vec<String>) -> String {
        serde_json::to_string(&OrchestrationCompactRequest {
            event_paths: vec!["ledger/orchestration/2026-11-30/01JEVENT.json".into()],
            fencing_token: 7,
            lock_path: "locks/orchestration.compaction.lock.json".into(),
            request_id: None,
            required_fold_capabilities,
        })
        .expect("serialize request")
    }

    #[test]
    fn compactors_released_before_fold_capabilities_refuse_capability_dependent_requests() {
        let plain = request(Vec::new());
        assert!(!plain.contains("required_fold_capabilities"), "{plain}");
        serde_json::from_str::<DeployedCompactRequest>(&plain)
            .expect("requests without capability-dependent work stay compatible");

        let bound = request(vec!["dependency_release.verified_output.v1".into()]);
        let error = serde_json::from_str::<DeployedCompactRequest>(&bound)
            .expect_err("a deployed compactor must refuse instead of folding");
        assert!(
            error.to_string().contains("required_fold_capabilities"),
            "{error}"
        );
        let parsed: OrchestrationCompactRequest =
            serde_json::from_str(&bound).expect("current compactors parse the field");
        assert_eq!(
            parsed.required_fold_capabilities,
            ["dependency_release.verified_output.v1"]
        );
    }

    #[test]
    fn a_response_from_an_older_compactor_does_not_confirm_a_publication() {
        let response: super::OrchestrationCompactionResponse =
            serde_json::from_value(serde_json::json!({
                "events_processed": 1,
                "manifest_revision": "01J",
                "visibility_status": "visible"
            }))
            .expect("the released response shape");
        assert!(!response.published);
    }
}
