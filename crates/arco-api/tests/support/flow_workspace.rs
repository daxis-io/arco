use std::sync::Arc;

use arco_core::{ScopedStorage, storage::StorageBackend};
use arco_flow::orchestration::compactor::MicroCompactor;

/// Called once when a test allocates the API's default Flow scope.
#[allow(clippy::expect_used)]
pub fn provision(backend: Arc<dyn StorageBackend>) {
    let scope = ScopedStorage::new(backend, "test-tenant", "test-workspace").expect("workspace");
    futures::executor::block_on(MicroCompactor::provision_workspace(&scope))
        .expect("provision workspace");
}
