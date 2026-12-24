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
use tokio::time::timeout;

#[tokio::test(start_paused = true)]
async fn the_wrapper_delays_and_faults_the_counting_backend() {
    let counting = Arc::new(Backend::default());
    let delay = Duration::from_millis(20);
    let faults = Faults::new(counting.clone(), 1).with_delay(Kind::CreatePut, Delay::Fixed(delay));
    let create = |path| faults.put(path, "1".into(), WritePrecondition::DoesNotExist);
    let landed = |reply| matches!(reply, Ok(WriteResult::Success { .. }));

    // The backend keeps one call inside it until the other call has come back.
    let (entered, leave) = counting.arm("held", false);
    let writes = async {
        tokio::join!(create("held"), async {
            entered.await.unwrap();
            let other = create("other").await;
            leave.send(()).unwrap();
            other
        })
    };
    let bound = Duration::from_secs(60);
    let (held, other) = timeout(bound, writes).await.expect("no overlap");
    assert!(landed(held) && landed(other));
    assert_eq!(faults.max_in_flight(), 2);

    let mut late = faults.fail_write_and_land_later("late", 1);
    assert!(create("late").await.is_err());
    assert_eq!(counting.counts.snapshot()[4], 2);
    let landing = timeout(bound, late.land()).await;
    assert!(landed(landing.unwrap_or_else(|_| {
        panic!(
            "timed out waiting for the late write, unmatched: {:?}",
            faults.unfired()
        )
    })));
    assert_eq!(counting.counts.snapshot()[4], 3);
}
