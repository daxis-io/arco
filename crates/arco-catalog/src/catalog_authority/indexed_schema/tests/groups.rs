//! Ordered groups through the same publisher used by direct create requests.

use super::*;
use crate::catalog_authority::indexed_catalog::NewCatalog;
use crate::catalog_authority::indexed_commit::{Command, Create, Publisher};
use crate::catalog_authority::indexed_records::CatalogBody;
use arco_indexed_state::Resolution;

fn publisher(writer: &IndexedSchemaWriter) -> Publisher<'_> {
    Publisher::new(
        &writer.authority,
        &writer.storage,
        writer.immutable_reads.as_ref(),
        &writer.active_marker,
        false,
    )
}

fn create<'a>(
    authority: &Authority,
    who: &str,
    name: &'a str,
    label: &str,
    description: Option<&'a str>,
) -> Command<'a> {
    let caller = caller(who);
    let schema = NewSchema {
        id: Uuid::now_v7().to_string(),
        name,
        catalog: "parent",
        description,
    };
    let key = key_of(label);
    Command::freeze(authority, caller, Create::Schema(schema), Some(&key)).unwrap()
}

#[tokio::test]
async fn a_lost_group_reply_keeps_order_and_only_audits_selected_creates() {
    let fixture = allocated_command().await;
    let authority = &fixture.writer.authority;
    let mut publisher = publisher(&fixture.writer);
    // The oversized receipt fails after staging the schema, name and guard.
    // Its name must be available to the next request in this very revision.
    let large = "x".repeat(1_550);
    let commands = vec![
        create(authority, "alice", "sales", "key", None),
        create(authority, "alice", "sales", "key", None),
        create(authority, "alice", "other", "key", None),
        create(authority, "bob", "sales", "taken", None),
        create(authority, "alice", "inventory", "large", Some(&large)),
        create(authority, "bob", "inventory", "key", None),
    ];
    fixture.catalog.counts.reset();
    fixture.catalog.lose("/indexed/head", true);
    let group = publisher
        .commit(commands, &|scope, pin| {
            permitted()(scope, pin.into_position())
        })
        .await
        .unwrap();
    assert!(group.not_taken.is_empty());
    assert_eq!(group.outcomes.len(), 6);
    assert_eq!(group.work.put_attempts, 1);
    assert_eq!(fixture.catalog.counts.snapshot()[4], 1);
    let results = &group.outcomes;
    let first = results[0].as_ref().unwrap();
    let duplicate = results[1].as_ref().unwrap();
    assert_eq!(first.response.get(), duplicate.response.get());
    assert_eq!(first.revision, duplicate.revision);
    assert!(matches!(
        results[2],
        Err(CatalogError::PreconditionFailed { .. })
    ));
    assert!(matches!(
        results[3],
        Err(CatalogError::AlreadyExists { .. })
    ));
    assert!(matches!(results[4], Err(CatalogError::Validation { .. })));
    let last = results[5].as_ref().unwrap();
    assert_eq!(first.revision, last.revision);

    let mut expected = Vec::new();
    let rows = written(authority, &first.revision).await;
    let revision = first.revision.revision();
    for (number, who, name, result) in [(0, "alice", "sales", first), (1, "bob", "inventory", last)]
    {
        let body: SchemaBody = serde_json::from_str(result.response.get()).unwrap();
        assert_eq!(body.name, name);
        let receipt = receipt_of(authority, who, "key");
        assert_eq!(rows[&receipt]["command"], number);
        expected.extend(cells_of(&body.id, name, revision, number, Some(receipt)));
    }
    expected.sort();
    assert_eq!(rows.into_keys().collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn a_mixed_group_publishes_catalog_and_schema_together() {
    let fixture = allocated_command().await;
    let authority = &fixture.writer.authority;
    let mut publisher = publisher(&fixture.writer);
    let input = NewCatalog {
        id: Uuid::now_v7().to_string(),
        name: "new_catalog",
    };
    let caller = caller("alice");
    let key = key_of("new");
    let commands = vec![
        Command::freeze(authority, caller, Create::Catalog(input), Some(&key)).unwrap(),
        create(authority, "bob", "sales", "sales", None),
    ];
    let load = |_, named: MetastoreLedgerWatermark| {
        assert_eq!(named, position());
        std::future::ready(Ok(authorizer_with_catalog_grant(&named, true, true)))
    };
    let group = publisher
        .commit(commands, &|scope, pin| load(scope, pin.into_position()))
        .await
        .unwrap();
    assert_eq!(group.work.put_attempts, 1);
    assert!(group.not_taken.is_empty());
    let catalog = group.outcomes[0].as_ref().unwrap();
    let schema = group.outcomes[1].as_ref().unwrap();
    assert_eq!(catalog.revision, schema.revision);
    let first: CatalogBody = serde_json::from_str(catalog.response.get()).unwrap();
    let second: SchemaBody = serde_json::from_str(schema.response.get()).unwrap();
    assert_eq!(first.name, "new_catalog");
    assert_eq!(second.catalog, "parent");
    assert_eq!(second.name, "sales");
    let rows = written(authority, &catalog.revision).await;
    for (number, family) in [(0, "create_catalog"), (1, "create_schema")] {
        let audit = format!("audit/{:020}/{number:02}", catalog.revision.revision());
        assert_eq!(rows[&audit]["family"], family);
    }
}

#[tokio::test]
async fn a_full_prefix_of_replays_leaves_the_suffix_in_order_without_writing() {
    let fixture = allocated_command().await;
    let writer = &fixture.writer;
    let mut publisher = publisher(writer);
    let command = |name: &'static str| create(&writer.authority, "alice", name, name, None);
    let original = writer
        .create_schema("parent", "a", None, options("alice", "a"), permitted())
        .await
        .unwrap();
    let mut commands = (0..64).map(|_| command("a")).collect::<Vec<_>>();
    commands.extend([command("b"), command("c")]);
    fixture.catalog.counts.reset();
    let prefix = publisher
        .commit(commands, &|scope, pin| {
            permitted()(scope, pin.into_position())
        })
        .await
        .unwrap();
    assert_eq!(prefix.outcomes.len(), 64);
    assert_eq!(prefix.not_taken.len(), 2);
    for result in prefix.outcomes {
        let replay = result.unwrap();
        assert_eq!(replay.revision, original.revision);
        assert_eq!(replay.response.get(), original.response.get());
    }
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
    let suffix = publisher
        .commit(prefix.not_taken, &|scope, pin| {
            permitted()(scope, pin.into_position())
        })
        .await
        .unwrap();
    assert!(suffix.not_taken.is_empty());
    assert_eq!(suffix.outcomes.len(), 2);
    for (result, name) in suffix.outcomes.into_iter().zip(["b", "c"]) {
        let created = result.unwrap();
        assert_eq!(
            created.revision.revision(),
            original.revision.revision() + 1
        );
        let body: SchemaBody = serde_json::from_str(created.response.get()).unwrap();
        assert_eq!(body.name, name);
    }
    assert_eq!(fixture.catalog.counts.snapshot()[4], 1);
}

#[tokio::test]
async fn an_unsettled_group_blocks_followers_until_its_base_is_fenced() {
    let fixture = allocated_command().await;
    let authority = &fixture.writer.authority;
    let mut publisher = publisher(&fixture.writer);
    let command = |name: &'static str| create(authority, "alice", name, name, None);
    fixture.catalog.counts.reset();
    fixture.catalog.lose("/indexed/head", false);
    for name in ["first", "later"] {
        let result = publisher
            .commit(vec![command(name)], &|scope, pin| {
                permitted()(scope, pin.into_position())
            })
            .await;
        assert!(matches!(
            result,
            Err(CatalogError::AmbiguousAuthorityOutcome { .. })
        ));
        assert_eq!(
            publisher.settle(&mut Work::default()).await.unwrap(),
            Resolution::Unclear
        );
    }
    assert_eq!(fixture.catalog.counts.snapshot()[4], 1);
    let next = MetastoreLedgerWatermark {
        sequence: 2,
        event_id: "advanced".into(),
    };
    publish_position(authority, next.clone()).await;
    assert_eq!(
        publisher.settle(&mut Work::default()).await.unwrap(),
        Resolution::NotPublished
    );
    let load = |_, named| {
        assert_eq!(named, next);
        std::future::ready(Ok(authorizer_at(&named, true)))
    };
    let group = publisher
        .commit(vec![command("first"), command("later")], &|scope, pin| {
            load(scope, pin.into_position())
        })
        .await
        .unwrap();
    assert_eq!(group.outcomes.len(), 2);
    assert!(group.outcomes.iter().all(Result::is_ok));
    assert_eq!(fixture.catalog.counts.snapshot()[4], 3);
}

#[tokio::test]
async fn disclosure_is_per_caller_and_does_not_reopen_a_settled_group() {
    let fixture = allocated_command().await;
    let authority = &fixture.writer.authority;
    let mut publisher = publisher(&fixture.writer);
    let catalog = NewCatalog {
        id: Uuid::now_v7().to_string(),
        name: "alice_catalog",
    };
    let commands = vec![
        Command::freeze(
            authority,
            caller("alice"),
            Create::Catalog(catalog),
            Some(&key_of("alice_catalog")),
        )
        .unwrap(),
        create(authority, "bob", "sales", "sales", None),
    ];
    let loads = AtomicUsize::new(0);
    // Same permission position, but the final caller evidence no longer
    // admits Alice. Bob still has access to his own schema result.
    let load = |_, named: MetastoreLedgerWatermark| {
        assert_eq!(named, position());
        let admission = loads.fetch_add(1, Ordering::SeqCst) == 0;
        std::future::ready(Ok(authorizer_with_catalog_grant(&named, true, admission)))
    };
    fixture.catalog.lose("/indexed/head", true);
    fixture.catalog.counts.reset();
    let group = publisher
        .commit(commands, &|scope, pin| load(scope, pin.into_position()))
        .await
        .unwrap();
    assert_eq!(loads.load(Ordering::SeqCst), 2);
    assert!(matches!(
        group.outcomes[0],
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    let saved = group.outcomes[1].as_ref().unwrap();
    assert_eq!(group.work.head_reads, 3);
    let rows = written(authority, &saved.revision).await;
    assert_eq!(rows.keys().filter(|k| k.starts_with("audit/")).count(), 2);
    let next = publisher
        .commit(
            vec![create(authority, "bob", "next", "next", None)],
            &|scope, pin| permitted()(scope, pin.into_position()),
        )
        .await
        .unwrap();
    assert_eq!(
        next.outcomes[0].as_ref().unwrap().revision.revision(),
        saved.revision.revision() + 1
    );
    assert_eq!(fixture.catalog.counts.snapshot()[4], 2);
}
