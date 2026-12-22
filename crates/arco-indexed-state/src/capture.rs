//! Read-only frozen selections. Retention and admission belong to the catalog owner.
use super::*;

/// A bounded exact-read session with no publication or retention capability.
pub struct CapturedRevision {
    authority: Authority,
    session: Session,
    encoded: Bytes,
    selected: Token,
}

/// In-process traversal of one frozen revision; no retention or deletion authority.
/// Progress survives bounded steps, but is not a durable restart checkpoint.
pub struct DependencyInventory {
    authority: Authority,
    encoded: Bytes,
    selected: Token,
    pending: Vec<Ref>,
    seen: BTreeMap<String, Ref>,
    paths: std::collections::BTreeSet<String>,
}

impl DependencyInventory {
    /// Reads at most eight new pages, within the normal range/byte session limits.
    /// Errors and cancellation leave progress unchanged. Each step uses cold caches.
    /// The owner admission check runs after reads, before any progress is committed.
    pub async fn advance<F>(&mut self, admit: impl FnOnce() -> F) -> Result<Work>
    where
        F: std::future::Future<Output = Result<()>>,
    {
        if self.pending.is_empty() {
            admit().await?;
            return Ok(Work::default());
        }
        let cold = Authority::with_head_codec(
            self.authority.context.storage.clone(),
            self.authority.context.framed,
        );
        let mut captured = cold.decode_capture_at(&self.encoded, Some(&self.selected))?;
        captured.session.read_paths = Some(Default::default());
        let token = captured.token().clone();
        cold.token(&token, &mut captured.session).await?;
        let mut pending = self.pending.clone();
        let mut added = BTreeMap::new();
        while added.len() < 8 {
            let Some(reference) = pending.pop() else {
                break;
            };
            if let Some(previous) = self
                .seen
                .get(&reference.digest)
                .or_else(|| added.get(&reference.digest))
            {
                if previous != &reference {
                    return Err(invalid("inventory page reference differs"));
                }
                continue;
            }
            if self.seen.len() + added.len() >= 100_000 {
                return Err(Error::Backpressure("capture inventory total page budget"));
            }
            let node = match cold.node(&reference, &mut captured.session).await {
                Ok(node) => node,
                Err(Error::Backpressure("selected read budget")) if !added.is_empty() => {
                    pending.push(reference);
                    break;
                }
                Err(error) => return Err(error),
            };
            added.insert(reference.digest.clone(), reference);
            if let Node::Branch(children) = node.as_ref() {
                pending.extend(children.iter().cloned());
            }
        }
        admit().await?;
        self.pending = pending;
        self.seen.extend(added);
        self.paths
            .extend(captured.session.read_paths.take().unwrap_or_default());
        Ok(captured.session.work)
    }

    /// Returns the complete conservative object inventory only after traversal ends.
    pub fn paths(&self) -> Option<Vec<String>> {
        self.pending
            .is_empty()
            .then(|| self.paths.iter().cloned().collect())
    }
}

/// Cold exact point-read results and the immutable objects consulted.
/// Object liveness and retention remain the catalog owner's responsibility.
pub struct ObservedRead {
    /// Results in requested order, including absence and duplicate keys.
    pub values: Vec<Option<Vec<u8>>>,
    /// Conservative sorted immutable object paths, including searched directories.
    pub paths: Vec<String>,
    /// Work for this cold request only.
    pub work: Work,
}

impl Authority {
    /// Selects one coherent current HEAD for an externally coordinated capture.
    /// This does not publish a retained root or protect any dependency.
    pub async fn capture_current(&self) -> Result<CapturedRevision> {
        let session = self.pin().await?;
        let selected = session.head.current.clone();
        self.freeze(session, selected)
    }

    /// Freezes an exact selected revision, including a packed or archived revision.
    /// This authenticates membership and the root page without protecting dependencies.
    pub async fn capture_at(&self, token: &Token) -> Result<CapturedRevision> {
        if token.scope != self.context.scope {
            return Err(invalid("token scope"));
        }
        let mut session = self.pin().await?;
        self.token(token, &mut session).await?;
        self.node(&token.state, &mut session).await?;
        self.freeze(session, token.clone())
    }

    fn freeze(&self, session: Session, selected: Token) -> Result<CapturedRevision> {
        let encoded = self.head_bytes(&session.head)?;
        Ok(CapturedRevision {
            authority: self.clone(),
            session,
            encoded,
            selected,
        })
    }

    /// Decodes a frozen selection supplied by a trusted capture-record owner.
    /// The owner must validate provenance, deadline and protection independently.
    pub fn decode_capture(&self, bytes: &[u8]) -> Result<CapturedRevision> {
        self.decode_capture_at(bytes, None)
    }

    /// Reopens a frozen selection with its optional explicit revision.
    ///
    /// The capture owner must bind the revision to the record. Membership is
    /// checked by reads and inventories, or explicitly with `verify_selected_root`.
    pub fn decode_capture_at(
        &self,
        bytes: &[u8],
        token: Option<&Token>,
    ) -> Result<CapturedRevision> {
        if bytes.len() > MAX_HEAD_BYTES {
            return Err(invalid("captured HEAD byte bound"));
        }
        let head = if self.context.framed {
            head_frame::decode_head(bytes)?
        } else {
            serde_json::from_slice(bytes)?
        };
        let selected = token.cloned().unwrap_or_else(|| head.current.clone());
        if selected.scope != self.context.scope || selected.revision > head.current.revision {
            return Err(invalid("captured token scope or sequence"));
        }
        let encoded = self.head_bytes(&head)?;
        Ok(CapturedRevision {
            authority: self.clone(),
            session: Session {
                read_paths: None,
                immutable_reads: None,
                head,
                version: String::new(),
                pending: BTreeMap::new(),
                indexes: BTreeMap::new(),
                checkpoints: BTreeMap::new(),
                work: Work::default(),
            },
            encoded,
            selected,
        })
    }
}

impl CapturedRevision {
    /// Inventories object paths needed to read this revision under a frozen HEAD.
    ///
    /// Traverses every current-state page using a fresh cache and the existing
    /// 32-range/512-KiB session budget and a 256-page traversal limit.
    /// Errors return no partial inventory.
    /// Paths can conservatively include directories searched during resolution.
    /// This neither registers protection nor inventories other historical tokens.
    pub async fn dependency_paths(&self) -> Result<(Vec<String>, Work)> {
        let cold = Authority::with_head_codec(
            self.authority.context.storage.clone(),
            self.authority.context.framed,
        );
        let mut captured = cold.decode_capture_at(&self.encoded, Some(&self.selected))?;
        captured.session.read_paths = Some(Default::default());
        let token = captured.token().clone();
        cold.token(&token, &mut captured.session).await?;
        let mut pending = vec![token.state];
        let mut seen = BTreeMap::new();
        while let Some(reference) = pending.pop() {
            if let Some(previous) = seen.get(&reference.digest) {
                if previous != &reference {
                    return Err(invalid("inventory page reference differs"));
                }
                continue;
            }
            // Inline pages are bounded by HEAD; external pages by the read budget.
            if seen.len() >= 256 {
                return Err(Error::Backpressure("capture inventory page budget"));
            }
            let node = cold.node(&reference, &mut captured.session).await?;
            seen.insert(reference.digest.clone(), reference);
            if let Node::Branch(children) = node.as_ref() {
                pending.extend(children.iter().cloned());
            }
        }
        Ok((
            captured
                .session
                .read_paths
                .take()
                .unwrap_or_default()
                .into_iter()
                .collect(),
            captured.session.work,
        ))
    }

    /// Starts a resumable cold traversal, off the foreground mutation path.
    /// Complete paths remain unavailable until every selected page is visited.
    pub fn inventory(&self) -> DependencyInventory {
        DependencyInventory {
            authority: self.authority.clone(),
            encoded: self.encoded.clone(),
            selected: self.selected.clone(),
            pending: vec![self.token().state.clone()],
            seen: BTreeMap::new(),
            paths: Default::default(),
        }
    }

    /// Reads requested keys through cold caches and reports every consulted object.
    /// The source remains frozen; no live HEAD selection or retention mutation occurs.
    pub async fn get_many_cold(&self, keys: &[&str]) -> Result<ObservedRead> {
        let cold = Authority::with_head_codec(
            self.authority.context.storage.clone(),
            self.authority.context.framed,
        );
        let mut captured = cold.decode_capture_at(&self.encoded, Some(&self.selected))?;
        captured.session.read_paths = Some(Default::default());
        let values = captured.get_many(keys).await?;
        Ok(ObservedRead {
            values,
            paths: captured
                .session
                .read_paths
                .take()
                .unwrap_or_default()
                .into_iter()
                .collect(),
            work: captured.session.work,
        })
    }

    /// Returns the selected token. A decoded capture must prove its membership before use.
    pub fn token(&self) -> &Token {
        &self.selected
    }

    /// Verifies exact membership and authenticates the selected root page.
    pub async fn verify_selected_root(&mut self) -> Result<()> {
        self.authority
            .token(&self.selected, &mut self.session)
            .await?;
        self.authority
            .node(&self.selected.state, &mut self.session)
            .await?;
        Ok(())
    }

    /// Returns bounded canonical HEAD bytes for the capture-record owner.
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }

    /// Returns cumulative engine work; capture-record I/O is accounted by its owner.
    pub fn work(&self) -> &Work {
        &self.session.work
    }

    /// Reads 1..=128 keys in order under this frozen selection and session budget.
    /// It never consults live HEAD or creates retention protection.
    pub async fn get_many(&mut self, keys: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        if keys.is_empty()
            || keys.len() > 128
            || keys.iter().any(|k| k.len() > index::MAX_KEY_BYTES)
        {
            return Err(invalid("captured lookup count or key byte bound"));
        }
        let token = self.token().clone();
        self.authority.token(&token, &mut self.session).await?;
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            values.push(
                self.authority
                    .value(&token.state, key, &mut self.session)
                    .await?,
            );
        }
        Ok(values)
    }
}

#[cfg(test)]
use crate::cache_test_support as support;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn historical_capture_checks_full_membership_without_writing() {
        let backend = Arc::new(support::Backend::default());
        let authority = Authority::new_framed(backend.storage("historical"));
        let original = authority.initialize_empty().await.unwrap();
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("key", b"new".to_vec()).await.unwrap();
        txn.publish().await.unwrap();
        backend.counts.reset();
        let captured = authority.capture_at(&original).await.unwrap();
        assert_eq!(captured.work().head_reads, 1);
        assert_eq!(backend.counts.snapshot()[4], 0);
        let mut different = original.clone();
        different.logical_id = "0".repeat(64);
        assert!(authority.capture_at(&different).await.is_err());
        let mut mismatched = authority
            .decode_capture_at(captured.encoded(), Some(&different))
            .unwrap();
        assert!(mismatched.get_many(&["key"]).await.is_err());
        assert!(mismatched.dependency_paths().await.is_err());
    }

    #[tokio::test]
    async fn resumable_large_inventory_is_cold_complete_and_bounded() {
        for (framed, schemas) in [(false, 10_000), (true, 10_000), (true, 100_000)] {
            let backend = Arc::new(support::Backend::default());
            let storage = backend.storage("inventory");
            let authority = Authority::with_head_codec(storage.clone(), framed);
            authority
                .initialize_fixture("catalog", schemas)
                .await
                .unwrap();
            let captured = authority.capture_current().await.unwrap();
            assert!(captured.dependency_paths().await.is_err());
            let mut inventory = captured.inventory();
            assert!(inventory.paths().is_none());
            let mut steps = 0;
            while inventory.paths().is_none() {
                let work = inventory.advance(|| async { Ok(()) }).await.unwrap();
                assert!(work.range_reads <= 32 && work.bytes_read <= 512 * 1024);
                assert_eq!(work.head_reads, 0);
                steps += 1;
                assert!(steps < 10_000);
            }
            assert!(steps > 1);
            println!("framed={framed} schemas={schemas} steps={steps}");
            let paths = inventory.paths().unwrap();
            assert!(paths.windows(2).all(|p| p[0] < p[1]));
            // Isolated memory fixture: only the observed closure survives.
            for object in storage
                .list("experiments/indexed-journal-v3/")
                .await
                .unwrap()
            {
                if !paths.iter().any(|p| p == object.as_str()) {
                    storage.delete(object.as_str()).await.unwrap();
                }
            }
            let cold = Authority::with_head_codec(storage, framed);
            for name in ["existing_000000", "existing_005000", "existing_009999"] {
                let mut reader = cold.decode_capture(captured.encoded()).unwrap();
                let keys = ["catalog/catalog".to_owned(), schema_key("catalog", name)];
                assert!(
                    reader
                        .get_many(&[&keys[0], &keys[1]])
                        .await
                        .unwrap()
                        .iter()
                        .all(Option::is_some)
                );
            }
            assert_eq!(
                inventory
                    .advance(|| async { Ok(()) })
                    .await
                    .unwrap()
                    .range_reads,
                0
            );
        }
    }

    #[tokio::test]
    async fn error_and_cancellation_do_not_advance_inventory() {
        let backend = Arc::new(support::Backend::default());
        let storage = backend.storage("retry");
        let authority = Authority::new(storage.clone());
        authority
            .initialize_fixture("catalog", 1_000)
            .await
            .unwrap();
        let captured = authority.capture_current().await.unwrap();
        let mut inventory = captured.inventory();
        assert!(
            inventory
                .advance(|| async { Err(invalid("owner deadline expired")) })
                .await
                .is_err()
        );
        assert!(inventory.seen.is_empty() && inventory.paths.is_empty());
        let pending = inventory.pending.clone();
        let mut blocked_admission = Box::pin(inventory.advance(std::future::pending::<Result<()>>));
        tokio::select! {
            biased;
            _ = &mut blocked_admission => panic!("admission unexpectedly completed"),
            _ = tokio::task::yield_now() => {}
        }
        drop(blocked_admission);
        assert_eq!(inventory.pending, pending);
        assert!(inventory.seen.is_empty() && inventory.paths.is_empty());
        // Poll once and cancel while the backend is blocked; no progress is committed.
        let gate = backend.gate.lock().await;
        let mut future = Box::pin(inventory.advance(|| async { Ok(()) }));
        tokio::select! {
            biased;
            _ = &mut future => panic!("blocked storage unexpectedly completed"),
            _ = tokio::task::yield_now() => {}
        }
        drop(future);
        drop(gate);
        assert!(inventory.seen.is_empty());
        let cold = Authority::new(storage.clone());
        let mut selected = cold.decode_capture(captured.encoded()).unwrap();
        let state = selected.token().state.clone();
        let node = cold.node(&state, &mut selected.session).await.unwrap();
        let Node::Branch(children) = node.as_ref() else {
            panic!("fixture must branch")
        };
        // Root succeeds before its first child fails; no part of the step may commit.
        let path = page_path(&children.last().unwrap().digest);
        let bytes = storage.get_raw(&path).await.unwrap();
        storage.delete(&path).await.unwrap();
        assert!(inventory.advance(|| async { Ok(()) }).await.is_err());
        assert!(inventory.seen.is_empty());
        storage
            .put_raw(&path, bytes, arco_core::WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        while inventory.paths().is_none() {
            inventory.advance(|| async { Ok(()) }).await.unwrap();
        }
    }
}
