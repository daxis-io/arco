//! Drive the opt-in queue through signed requests, including disconnects on
//! both sides of admission. Every pause is a storage barrier, never a sleep.

use super::*;

async fn queued(store: &Metastore) -> Router {
    let mut config = store.tenant_config();
    config.indexed_catalog_queue = true;
    // The default 50-request burst would mask the queue's 64-member bound.
    config.rate_limit.burst_size = 128;
    Box::pin(store.open(config)).await.unwrap().test_router()
}

#[tokio::test]
async fn queued_singleton_keeps_the_direct_warm_budget() {
    let store = Metastore::registered(true).await;
    let server = queued(&store).await;
    assert_eq!(
        create(&server, SUBJECT, "seed", "seed").await.status,
        StatusCode::CREATED
    );
    assert_eq!(get(&server, SUBJECT, "seed").await.status, StatusCode::OK);
    store.take_calls();
    store.data.steps.take();
    store.data.identity_heads.store(0, Ordering::Relaxed);

    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    store.assert_warm_calls("queued create", 15, 6, 1);
    let read = get(&server, SUBJECT, "sales").await;
    assert_eq!(read.status, StatusCode::OK);
    assert_eq!(read.raw, created.raw);
    store.assert_warm_calls("get", 12, 4, 0);
    assert_eq!(create(&server, SUBJECT, "k1", "sales").await, created);
    store.assert_warm_calls("queued replay", 12, 5, 0);
}

#[tokio::test]
async fn a_lost_queued_reply_keeps_each_callers_key_and_outcome_separate() {
    let store = Metastore::registered(true).await;
    let server = queued(&store).await;
    store.take_calls();
    store.data.arm(Fault::LostAnswer);
    // Poll together in order. An unbound subject, a duplicate, a conflicting
    // use of a key and a malformed name must not poison either valid create.
    let commands = [
        (SUBJECT, "shared", "sales"),
        (ADMIN, "shared", "sales"),
        (SUBJECT, "shared", "sales"),
        (SUBJECT, "shared", "other"),
        (SUBJECT, "invalid", " "),
        ("tenant-login", "shared", "inventory"),
    ];
    let answers = futures::future::join_all(
        commands
            .iter()
            .map(|&(who, label, name)| create(&server, who, label, name)),
    )
    .await;
    assert_eq!(store.take_calls().0.put, 1);
    assert_eq!(answers[0].status, StatusCode::CREATED);
    assert_eq!(answers[1].status, StatusCode::FORBIDDEN);
    assert_eq!(answers[2], answers[0]);
    assert_eq!(answers[3].status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(answers[4].status, StatusCode::BAD_REQUEST);
    assert_eq!(answers[5].status, StatusCode::CREATED);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
    assert_eq!(audit[0]["principal"], ADMIN);
    assert_eq!(audit[1]["principal"], TENANT_ADMIN);
    let reopened = store.tenant_server().await;
    store.take_calls();
    for index in [0, 5] {
        let (who, label, name) = commands[index];
        assert_eq!(answers[index].body["name"], name);
        let replay = create(&reopened, who, label, name).await;
        assert_eq!(replay.status, StatusCode::CREATED);
        assert_eq!(replay.raw, answers[index].raw);
    }
    store.assert_read_only();
}

#[tokio::test]
async fn queue_rejects_overflow_without_io_and_only_drops_unsealed_disconnects() {
    let store = Metastore::registered(true).await;
    let server = queued(&store).await;
    let (arrived, resume) = store.data.arm_paused(Fault::Delay);
    let mut leader = Box::pin(create(&server, SUBJECT, "leader", "leader"));
    tokio::select! {
        reached = arrived => reached.unwrap(),
        answer = &mut leader => panic!("missed queued submission: {answer:?}"),
    }
    store.take_calls();

    // Hold 63 pending responses behind the sealed leader. Avoid an incidental
    // Tokio cooperative yield while polling each router up to its response.
    let mut waiting = Vec::new();
    for _ in 0..62 {
        let mut call = Box::pin(tokio::task::unconstrained(create(
            &server,
            SUBJECT,
            "abandoned",
            "abandoned",
        )));
        assert!(futures::poll!(&mut call).is_pending());
        waiting.push(call);
    }
    let mut last = Box::pin(tokio::task::unconstrained(create(
        &server, SUBJECT, "last", "last",
    )));
    assert!(futures::poll!(&mut last).is_pending());
    let full = tokio::time::timeout(
        Duration::from_secs(3),
        create(&server, SUBJECT, "overflow", "overflow"),
    )
    .await
    .expect("a full queue cannot wait for the blocked writer");
    assert_eq!(
        full.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        full.body
    );
    assert_eq!(full.body["code"], "CATALOG_WRITE_BUSY");
    assert!(full.retry_after);
    assert_eq!(store.take_calls(), (Counts::default(), Counts::default()));

    drop(leader);
    drop(waiting);
    resume.send(()).unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(5), last)
        .await
        .expect("a disconnect must not strand later callers");
    assert_eq!(completed.status, StatusCode::CREATED, "{}", completed.body);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
    assert_eq!(audit[0]["receipt"], key("leader"));
    assert_eq!(audit[1]["receipt"], key("last"));

    let fresh = store.tenant_server().await;
    store.take_calls();
    for name in ["abandoned", "overflow"] {
        assert_eq!(
            get(&fresh, SUBJECT, name).await.status,
            StatusCode::NOT_FOUND
        );
    }
    let replay = create(&fresh, SUBJECT, "leader", "leader").await;
    assert_eq!(replay.status, StatusCode::CREATED);
    assert_eq!(get(&fresh, SUBJECT, "leader").await.raw, replay.raw);
    store.assert_read_only();
}

#[tokio::test]
async fn an_inconclusive_attempt_blocks_followers_until_an_independent_writer_advances() {
    let store = Metastore::registered(true).await;
    let server = queued(&store).await;
    let peer = store.tenant_server().await;
    store.take_calls();
    store.data.arm(Fault::NotLanded);
    let first = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(first.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(first.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    assert!(first.retry_after);
    assert_eq!(store.take_calls().0.put, 1);

    let later = create(&server, SUBJECT, "k2", "inventory").await;
    assert_eq!(later.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(later.body["code"], "CATALOG_WRITE_BUSY");
    assert!(later.retry_after);
    store.assert_read_only();

    assert_eq!(
        create(&peer, SUBJECT, "k3", "peer").await.status,
        StatusCode::CREATED
    );
    for (label, name) in [("k1", "sales"), ("k2", "inventory")] {
        let answer = create(&server, SUBJECT, label, name).await;
        assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);
        assert_eq!(get(&peer, SUBJECT, name).await.raw, answer.raw);
    }
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (3, 3));
    assert_eq!(audit[0]["receipt"], key("k3"));
}

#[tokio::test]
async fn disabling_one_member_during_queued_recovery_preserves_the_other_reply() {
    let store = Metastore::registered(true).await;
    let server = queued(&store).await;
    let (arrived, resume) = store.data.arm_paused(Fault::LostAnswerPauseProof);
    let mut requests = Box::pin(futures::future::join(
        create(&server, SUBJECT, "k1", "sales"),
        create(&server, "tenant-login", "k2", "inventory"),
    ));
    tokio::select! {
        reached = arrived => reached.unwrap(),
        answers = &mut requests => panic!("missed recovery pin: {answers:?}"),
    }
    let head = store.head_version().await;
    store.disable().await;
    store.take_calls();
    resume.send(()).unwrap();
    let (withheld, accepted) = requests.await;
    assert_eq!(withheld.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(withheld.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    assert_eq!(accepted.status, StatusCode::CREATED, "{}", accepted.body);
    assert_eq!(
        create(&server, SUBJECT, "k1", "sales").await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        create(&server, "tenant-login", "k2", "inventory").await,
        accepted
    );
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
}
