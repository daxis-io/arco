//! Offline allocation and explicit enrolled serving for one legacy catalog root.

use std::{io::Write as _, path::Path, process::ExitCode, sync::Arc};

use anyhow::{Context, Result, ensure};
use arco_catalog::storage_allocation::{CatalogAllocation, CatalogStorageProvisioner};
use arco_core::storage::StorageBackend;
use serde::Deserialize;
use uuid::Uuid;

pub async fn advance_authorization(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    let [path, operation_flag, operation, generation_flag, generation] = args.as_slice() else {
        anyhow::bail!(
            "usage: arco-api advance-catalog-authorization CONFIG --operation-id UUID --from-generation N"
        );
    };
    ensure!(
        operation_flag == "--operation-id" && generation_flag == "--from-generation",
        "expected --operation-id UUID --from-generation N"
    );
    let operation: Uuid = operation
        .parse()
        .context("invalid restore operation UUID")?;
    let generation: u64 = generation
        .parse()
        .context("invalid predecessor generation")?;
    let enrollment = Enrollment::load(Path::new(path))?;
    let owner = enrollment.owner(arco_storage::from_bucket(
        &enrollment.allocation.storage_bucket,
    )?)?;
    let confirmed = owner.advance_authorization(operation, generation).await?;
    writeln!(
        std::io::stdout().lock(),
        "Confirmed catalog authorization generation {confirmed} for restore operation {operation}"
    )?;
    Ok(ExitCode::SUCCESS)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    registry_bucket: String,
    allocation: CatalogAllocation,
}

impl Enrollment {
    pub fn load(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path).context("open catalog allocation configuration")?;
        let enrollment: Self =
            serde_json::from_reader(file).context("decode catalog allocation configuration")?;
        // Reject obvious aliases; deployment isolation still requires independently retained storage.
        let bucket_name = |value: &str| {
            value
                .trim()
                .split_once("://")
                .map_or_else(|| value.trim(), |(_, name)| name)
                .trim_end_matches('/')
                .to_string()
        };
        ensure!(
            bucket_name(&enrollment.registry_bucket)
                != bucket_name(&enrollment.allocation.storage_bucket),
            "allocation registry must use a separate bucket"
        );
        Ok(enrollment)
    }

    fn owner(&self, data: Arc<dyn StorageBackend>) -> Result<CatalogStorageProvisioner> {
        Ok(CatalogStorageProvisioner::new(
            arco_storage::from_bucket(&self.registry_bucket)?,
            data,
            self.allocation.clone(),
        )?)
    }

    pub async fn provision(&self) -> Result<()> {
        self.owner(arco_storage::from_bucket(&self.allocation.storage_bucket)?)?
            .provision()
            .await?;
        Ok(())
    }

    pub async fn open(
        &self,
        config: &arco_api::config::Config,
        data: Arc<dyn StorageBackend>,
    ) -> Result<Arc<dyn StorageBackend>> {
        ensure!(
            config.storage.bucket.as_deref() == Some(self.allocation.storage_bucket.as_str()),
            "ARCO_STORAGE_BUCKET must match the enrolled catalog bucket"
        );
        ensure!(
            config.compactor_url.is_none() && config.orchestration_compactor_url.is_none(),
            "enrolled serving requires in-process compaction"
        );
        ensure!(
            config.catalog_control_v1_root.is_none()
                && !config.control_store_operator_endpoints
                && config.worker_pull_pilot_path.is_none(),
            "enrolled serving currently supports only a legacy catalog root without operator or worker-pull endpoints"
        );
        Ok(self.owner(data)?.open().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrollment_configuration_requires_a_file_and_independent_bucket() -> Result<()> {
        let directory = tempfile::tempdir()?;
        assert!(Enrollment::load(&directory.path().join("missing.json")).is_err());
        for registry in ["catalog", "gs://catalog", "gs://catalog/"] {
            let mut file = tempfile::NamedTempFile::new_in(directory.path())?;
            let value = serde_json::json!({
                "registry_bucket": registry,
                "allocation": {
                    "tenant": "acme", "workspace": "production",
                    "storage_bucket": "gs://catalog",
                    "operation_id": uuid::Uuid::new_v4(), "adopt_existing": false
                }
            });
            std::io::Write::write_all(&mut file, &serde_json::to_vec(&value)?)?;
            assert!(Enrollment::load(file.path()).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn enrollment_refuses_unsupported_topology_before_opening_storage() -> Result<()> {
        let enrollment = Enrollment {
            registry_bucket: "s3://registry".into(),
            allocation: CatalogAllocation {
                tenant: "acme".into(),
                workspace: "production".into(),
                storage_bucket: "s3://catalog".into(),
                operation_id: uuid::Uuid::new_v4(),
                adopt_existing: false,
            },
        };
        let data = Arc::new(arco_core::storage::MemoryBackend::new());
        let mut config = arco_api::config::Config::default();
        assert!(enrollment.open(&config, data.clone()).await.is_err());
        config.storage.bucket = Some(enrollment.allocation.storage_bucket.clone());
        config.compactor_url = Some("http://compactor".into());
        let error = enrollment
            .open(&config, data.clone())
            .await
            .err()
            .context("external compactor accepted")?;
        assert!(error.to_string().contains("in-process compaction"));
        config.compactor_url = None;
        config.control_store_operator_endpoints = true;
        let error = enrollment
            .open(&config, data)
            .await
            .err()
            .context("operator endpoints accepted")?;
        assert!(error.to_string().contains("legacy catalog root"));
        Ok(())
    }
}
