use super::*;

fn configured(
    backend: Arc<PauseCheckpointPutBackend>,
    workspace: &str,
    prefix: &str,
    domain: &str,
) -> ControlMvpStateStore {
    let storage = ScopedStorage::new(backend, "tenant", workspace)
        .unwrap()
        .with_storage_prefix(prefix)
        .unwrap();
    ControlMvpStateStore::new(storage, StateScope::new("tenant", workspace, domain)).unwrap()
}

fn assert_no_io(backend: &PauseCheckpointPutBackend) {
    assert_eq!(backend.native_reads.load(Ordering::SeqCst), 0);
    assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 0);
    assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 0);
    assert_eq!(backend.put_attempts.load(Ordering::SeqCst), 0);
}

#[test]
fn token_evidence_input_binds_backend_root_scope_and_reader_layout_without_io() {
    let backend = PauseCheckpointPutBackend::new();
    let store = configured(backend.clone(), "workspace", "first", "catalog");
    let token = store
        .token("selected".into(), 7)
        .with_manifest_witness("1".repeat(64));
    let input = ControlReadInput::bind(&store, &token).unwrap();
    let clone = store.clone();
    let (actual, digest) = input.for_store(&clone).unwrap();
    assert_eq!(actual, &token);
    assert_eq!(digest, "1".repeat(64));
    let foreign_backend = PauseCheckpointPutBackend::new();
    let mut other_layout = store.clone();
    other_layout.authority_format = 8;
    for other in [
        configured(foreign_backend.clone(), "workspace", "first", "catalog"),
        configured(backend.clone(), "workspace", "second", "catalog"),
        configured(backend.clone(), "other", "first", "catalog"),
        configured(backend.clone(), "workspace", "first", "permissions"),
        other_layout,
    ] {
        assert!(input.for_store(&other).is_err());
    }
    assert_no_io(&backend);
    assert_no_io(&foreign_backend);
}

#[test]
fn token_evidence_identity_equality_does_not_admit_a_different_witness() {
    let backend = PauseCheckpointPutBackend::new();
    let store = configured(backend.clone(), "workspace", "first", "catalog");
    let token = store
        .token("selected".into(), 7)
        .with_manifest_witness("1".repeat(64));
    let other = token.clone().with_manifest_witness("2".repeat(64));
    assert_eq!(token, other); // Existing identity semantics deliberately remain.
    assert_ne!(token.authority_evidence, other.authority_evidence);
    assert_ne!(
        token.manifest_witness().unwrap(),
        other.manifest_witness().unwrap()
    );
    let missing = store.token("selected".into(), 7);
    assert!(matches!(
        ControlReadInput::bind(&store, &missing),
        Err(CatalogError::InvariantViolation { .. })
    ));
    let wrong_scope = store
        .token("selected".into(), 7)
        .with_manifest_witness("1".repeat(64));
    let other_store = configured(backend.clone(), "other", "first", "catalog");
    assert!(ControlReadInput::bind(&other_store, &wrong_scope).is_err());
    assert_no_io(&backend);
}

#[tokio::test]
async fn token_evidence_unknown_and_indexed_layouts_never_dispatch_or_publish() {
    for bytes in [
        br#"{"format_version":10}"#.as_slice(),
        br#"{"format":"arco-indexed-journal-probe-v3"}"#.as_slice(),
        br#"{"format_version":9,"format":"arco-indexed-journal-probe-v4"}"#.as_slice(),
    ] {
        let backend = PauseCheckpointPutBackend::new();
        let store = configured(backend.clone(), "workspace", "first", "catalog");
        let id = "unsupported-layout";
        store
            .storage
            .put(
                &store.paths.manifest_object(id),
                Bytes::copy_from_slice(bytes),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        backend.put_attempts.store(0, Ordering::SeqCst);
        // A crate-local test input is not a production token issuance path.
        let token = store
            .token(id.into(), 1)
            .with_manifest_witness(sha256_hex(bytes));
        assert!(matches!(
            store.read_at(token).await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        assert_eq!(backend.put_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn token_evidence_missing_witness_and_bad_checksum_never_select_a_reader() {
    let backend = PauseCheckpointPutBackend::new();
    let store = configured(backend.clone(), "workspace", "first", "catalog");
    let missing = store.token("missing-witness".into(), 1);
    assert!(matches!(
        store.read_at(missing).await,
        Err(CatalogError::InvariantViolation { .. })
    ));
    assert_no_io(&backend);

    for bytes in [
        br#"{"format":"arco-indexed-journal-probe-v3"}"#.as_slice(),
        b"not json".as_slice(),
    ] {
        let id = if bytes.starts_with(b"{") {
            "indexed"
        } else {
            "malformed"
        };
        store
            .storage
            .put(
                &store.paths.manifest_object(id),
                Bytes::copy_from_slice(bytes),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        backend.put_attempts.store(0, Ordering::SeqCst);
        let token = store
            .token(id.into(), 1)
            .with_manifest_witness("0".repeat(64));
        // Even an unsupported header is not classified until its checksum matches.
        assert!(matches!(
            store.read_at(token).await,
            Err(CatalogError::InvariantViolation { .. })
        ));
        if id == "malformed" {
            let token = store
                .token(id.into(), 1)
                .with_manifest_witness(sha256_hex(bytes));
            assert!(matches!(
                store.read_at(token).await,
                Err(CatalogError::Serialization { .. })
            ));
        }
        assert_eq!(backend.put_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn token_evidence_supported_control_reader_and_unwitnessed_model_are_preserved() {
    let (backend, store, _, _) = native_head_store().await;
    let token = store.current_state_token().await.unwrap();
    backend.put_attempts.store(0, Ordering::SeqCst);
    let reader = store.read_at(token).await.unwrap();
    assert_eq!(
        reader.get(b"key").await.unwrap(),
        Some(Bytes::from_static(b"value"))
    );
    assert_eq!(backend.put_attempts.load(Ordering::SeqCst), 0);

    let model = super::super::super::model::ModelStateStore::new(store.scope.clone());
    let mut txn = model.begin_txn(TxnOptions::default()).await.unwrap();
    txn.put(b"key", Bytes::from_static(b"model")).await.unwrap();
    let token = txn.commit().await.unwrap().into_state_token();
    assert!(token.authority_evidence.is_none());
    assert_eq!(
        model
            .read_at(token)
            .await
            .unwrap()
            .get(b"key")
            .await
            .unwrap(),
        Some(Bytes::from_static(b"model"))
    );
}
