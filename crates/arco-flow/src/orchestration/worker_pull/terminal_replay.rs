use super::{
    AcceptedIdentity, FoldState, OrchestrationManifest, Phase, PullError, PullResult, PullState,
    WorkerPull, history_budget::FIXTURE_HISTORY_TASKS,
    selected_terminal::settled_compute_trigger_millis,
};
use crate::{error::Error, orchestration::compactor::RunState};
use arco_core::{
    canonical_json::to_canonical_bytes,
    storage::{WritePrecondition, WriteResult},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const MAX_WAVE_BYTES: usize = 256 * 1024;
pub(super) const INVALID_WAVE: &str = "fixture terminal wave is missing or changed";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TerminalRef {
    digest: String,
    pub(super) bytes: usize,
}

impl TerminalRef {
    pub(super) fn path(&self) -> String {
        format!("state/orchestration/fixture-terminal/{}.json", self.digest)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TerminalRun {
    pub(super) identity: AcceptedIdentity,
    pub(super) state: RunState,
    completed_at: DateTime<Utc>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TerminalWave {
    revision: String,
    pub(super) runs: BTreeMap<String, TerminalRun>,
}

impl WorkerPull {
    pub(super) async fn capture_fixture_terminal_wave<'a>(
        &self,
        manifest: &OrchestrationManifest,
        fold: &FoldState,
        state: &PullState,
        run_ids: impl IntoIterator<Item = &'a String>,
    ) -> PullResult<TerminalWave> {
        if !self.fixture_terminal_replay || state.fixture_terminal_wave.is_some() {
            return Err(PullError::Conflict("fixture terminal cut is unavailable"));
        }
        let mut runs = BTreeMap::new();
        for run_id in run_ids {
            let identity = state
                .accepted_runs
                .get(run_id)
                .ok_or(PullError::Conflict("fixture run is not accepted"))?;
            if settled_compute_trigger_millis(&self.storage, fold, state, run_id, identity)
                .await
                .is_none()
            {
                return Err(PullError::Conflict("fixture run is not settled"));
            }
            let run = fold.runs.get(run_id).ok_or(PullError::RunNotFound)?;
            let completed_at = run.completed_at.ok_or(PullError::Retryable(INVALID_WAVE))?;
            runs.insert(
                run_id.clone(),
                TerminalRun {
                    identity: identity.clone(),
                    state: run.state,
                    completed_at,
                },
            );
        }
        if runs.is_empty() {
            return Err(PullError::Conflict("fixture terminal wave is empty"));
        }
        Ok(TerminalWave {
            revision: manifest.revision_ulid.clone(),
            runs,
        })
    }

    pub(super) async fn stage_fixture_terminal_wave(
        &self,
        wave: &TerminalWave,
    ) -> PullResult<TerminalRef> {
        let bytes =
            to_canonical_bytes(wave).map_err(|error| Error::serialization(error.to_string()))?;
        if bytes.len() > MAX_WAVE_BYTES {
            return Err(PullError::Conflict(
                "fixture terminal wave exceeds its byte limit",
            ));
        }
        let reference = TerminalRef {
            digest: hex::encode(Sha256::digest(&bytes)),
            bytes: bytes.len(),
        };
        match self
            .storage
            .put_raw(
                &reference.path(),
                bytes.into(),
                WritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => {}
            WriteResult::PreconditionFailed { .. } => {
                if self.read_fixture_terminal_wave(&reference).await? != *wave {
                    return Err(PullError::Retryable(INVALID_WAVE));
                }
            }
        }
        Ok(reference)
    }

    pub(super) async fn read_fixture_terminal_wave(
        &self,
        reference: &TerminalRef,
    ) -> PullResult<TerminalWave> {
        let invalid = || PullError::Retryable(INVALID_WAVE);
        if reference.bytes > MAX_WAVE_BYTES {
            return Err(invalid());
        }
        let bytes = self
            .storage
            .get_raw(&reference.path())
            .await
            .map_err(|_| invalid())?;
        if bytes.len() != reference.bytes || hex::encode(Sha256::digest(&bytes)) != reference.digest
        {
            return Err(invalid());
        }
        serde_json::from_slice::<TerminalWave>(&bytes).map_err(|_| invalid())
    }

    pub(super) async fn apply_fixture_terminal_cut(
        &self,
        manifest: &OrchestrationManifest,
        fold: &FoldState,
        state: &mut PullState,
        reference: TerminalRef,
    ) -> PullResult<()> {
        let staged = self.read_fixture_terminal_wave(&reference).await?;
        let expected = self
            .capture_fixture_terminal_wave(manifest, fold, state, staged.runs.keys())
            .await?;
        if staged != expected {
            return Err(PullError::Conflict(INVALID_WAVE));
        }
        state
            .accepted_runs
            .retain(|run_id, _| !staged.runs.contains_key(run_id));
        state.fixture_terminal_wave = Some(reference);
        Ok(())
    }

    pub(super) async fn load_fixture_terminal_runs(
        &self,
        fold: &FoldState,
        state: &mut PullState,
    ) -> PullResult<()> {
        let Some(reference) = &state.fixture_terminal_wave else {
            return Ok(());
        };
        if !self.fixture_terminal_replay {
            return Err(PullError::Conflict("fixture terminal replay is disabled"));
        }
        // Fenced fixture transactions require this evidence before deciding, including live work.
        let wave = self.read_fixture_terminal_wave(reference).await?;
        if wave.runs.is_empty()
            || wave.runs.len() > FIXTURE_HISTORY_TASKS
            || wave.runs.iter().any(|(id, run)| {
                !run.state.is_terminal()
                    || state.accepted_runs.contains_key(id)
                    || state
                        .accepted_runs
                        .values()
                        .any(|active| active.key == run.identity.key)
                    || fold.runs.contains_key(id)
                    || fold.tasks.keys().any(|(run_id, _)| run_id == id)
                    || state.receipts.values().any(|receipt| {
                        receipt.dispatch.run_id == *id
                            && (receipt.phase == Phase::Active || receipt.publishing_native_delta())
                    })
            })
        {
            return Err(PullError::Retryable(INVALID_WAVE));
        }
        state.fixture_terminal_runs = wave.runs;
        Ok(())
    }
}

impl PullState {
    pub(super) fn fixture_terminal_replay(
        &self,
        run_id: &str,
        plan_id: &str,
        hash: &str,
        key: &str,
    ) -> PullResult<bool> {
        if let Some(run) = self.fixture_terminal_runs.get(run_id) {
            if run.identity.plan_id == plan_id
                && run.identity.sha256 == hash
                && run.identity.key == key
            {
                return Ok(true);
            }
            return Err(PullError::Conflict("run has a different accepted plan"));
        }
        if self
            .fixture_terminal_runs
            .values()
            .any(|run| run.identity.key == key)
        {
            return Err(PullError::Conflict("run key has a different accepted plan"));
        }
        Ok(false)
    }

    pub(crate) fn fixture_terminal_cut_matches(
        &self,
        before: &Self,
        projected_before: &FoldState,
        projected_after: &FoldState,
    ) -> bool {
        if self.fixture_terminal_wave == before.fixture_terminal_wave {
            return true;
        }
        // Only the existing retention fold may remove the cut's projections.
        // The same successor must carry the reference and the projection cut.
        self.receipts == before.receipts
            && self.permits == before.permits
            && before.accepted_runs.keys().all(|id| {
                let removed = !self.accepted_runs.contains_key(id);
                let run_removed = projected_before.runs.contains_key(id)
                    && !projected_after.runs.contains_key(id);
                let tasks_removed = projected_before
                    .tasks
                    .keys()
                    .filter(|(run_id, _)| run_id == id)
                    .all(|key| !projected_after.tasks.contains_key(key));
                run_removed == removed && (!removed || tasks_removed)
            })
    }
}
