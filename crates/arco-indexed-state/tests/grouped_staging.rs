//! Local release measurement for groups of synthetic four-cell schema creates.
//! Run with `cargo test --release -p arco-indexed-state --test grouped_staging -- --ignored --nocapture`.
//! This measures the engine only. There is no HTTP, admission queue or remote storage.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Instant;

use arco_indexed_state::{Authority, FIXTURE_ALLOCATION};

mod support;

#[tokio::test]
#[ignore = "manual grouped staging measurement"]
async fn grouped_staging() {
    const RUNS: usize = 100;
    const WARMUP: usize = 5;
    const P50: usize = (RUNS * 50).div_ceil(100) - 1;
    const P95: usize = (RUNS * 95).div_ceil(100) - 1;
    for width in [1, 8, 16] {
        let mut staging = Vec::with_capacity(RUNS);
        let mut total = Vec::with_capacity(RUNS);
        for round in 0..WARMUP + RUNS {
            let backend = Arc::new(support::Backend::default());
            let storage = backend.storage("workspace");
            let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
            authority.initialize_empty().await.unwrap();
            let mut seed = authority.begin_points().await.unwrap();
            seed.put("kv/catalog/main", b"main".to_vec()).await.unwrap();
            let (base, _) = seed.publish().await.unwrap();
            let mut txn = authority.begin_points().await.unwrap();
            backend.counts.reset();

            let start = Instant::now();
            for i in 0..width {
                if i > 0 {
                    txn.next_command().unwrap();
                }
                let name = format!("schema_{i:02}");
                authority
                    .stage_create(&mut txn, "main", &name, &name)
                    .await
                    .unwrap();
            }
            let staged = start.elapsed();
            let (token, _) = txn.publish().await.unwrap();
            let elapsed = start.elapsed();

            assert_eq!(token.revision(), base.revision() + 1);
            assert_eq!(backend.counts.snapshot()[4], 1);
            let reader = Authority::new(storage, FIXTURE_ALLOCATION);
            let audit = reader
                .scan_at(&token, "audit/", "audit0", 128)
                .await
                .unwrap();
            assert_eq!(audit.entries.len(), width);
            if round >= WARMUP {
                staging.push(staged.as_micros());
                total.push(elapsed.as_micros());
            }
        }
        staging.sort_unstable();
        total.sort_unstable();
        println!(
            "width={width} samples={RUNS} stage_p50_us={} stage_p95_us={} stage_and_publish_p50_us={} stage_and_publish_p95_us={}",
            staging[P50], staging[P95], total[P50], total[P95]
        );
    }
}
