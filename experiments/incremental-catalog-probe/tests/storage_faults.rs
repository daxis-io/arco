//! The shared delay and fault wrapper works from this separate workspace.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "../../../crates/arco-indexed-state/tests/support/faults.rs"]
mod faults;
mod support;

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use faults::{Delay, Faults, Kind};
use std::sync::Arc;
use std::time::Duration;
use support::Backend;

#[tokio::test]
async fn the_wrapper_delays_and_faults_the_counting_backend() {
    let counting = Arc::new(Backend::default());
    let faults = Faults::new(counting.clone(), 1)
        .with_delay(Kind::CreatePut, Delay::Fixed(Duration::from_millis(20)));
    let late = faults.fail_write_and_land_later("a", 1);
    let create = |path| faults.put(path, "1".into(), WritePrecondition::DoesNotExist);
    let (failed, landed) = tokio::join!(create("a"), create("b"));
    assert!(failed.is_err());
    assert!(matches!(landed, Ok(WriteResult::Success { .. })));
    assert_eq!(faults.max_in_flight(), 2);
    assert_eq!(counting.counts.snapshot()[4], 1);
    let landing = late.land().await;
    assert!(matches!(landing, Ok(WriteResult::Success { .. })));
    assert_eq!(counting.counts.snapshot()[4], 2);
}
