//! Qualification transactions over the existing authenticated index.

use super::*;

/// One pinned indexed transaction. No authorization, retry receipt or outbox owner.
/// Discard it after any interpreter error. Storage-operation errors poison it.
pub struct PointTxn {
    authority: Authority,
    session: Session,
    root: Ref,
    revision: u64,
    logical_id: String,
    poisoned: bool,
    operations: usize,
}

/// Consumed, authority-bound preparation state from a versioned publication.
/// This is speculative write input, never a current-read or authorization capability.
pub struct Successor {
    owner: Arc<Context>,
    head: Head,
    version: String,
}

impl Successor {
    pub(super) fn selected(owner: Arc<Context>, head: Head, version: String) -> Option<Self> {
        (!version.is_empty()).then_some(Self {
            owner,
            head,
            version,
        })
    }
}

impl Authority {
    /// Pins one revision for production-interpreter qualification.
    /// This is not a production catalog write entry point.
    pub async fn begin_points(&self) -> Result<PointTxn> {
        let session = self.pin().await?;
        self.points_session(session)
    }

    /// Pins through the authority backend and fetches authenticated immutable ranges
    /// through a second handle to the same physical root. Publication uses the
    /// authority backend and its exact pinned version.
    ///
    /// The caller owns the physical binding and must recheck its admission before
    /// releasing any read-only result. Scope equality alone does not prove the
    /// handles name the same physical store.
    pub async fn begin_points_with_immutable_reads(
        &self,
        reads: ScopedAuthorityStore,
    ) -> Result<PointTxn> {
        if reads.scope() != self.context.storage.scope() {
            return Err(invalid("immutable read scope"));
        }
        let mut session = self.pin().await?;
        session.immutable_reads = Some(reads);
        self.points_session(session)
    }

    /// Prepares against the last successful publication without a new authority GET.
    /// Reads/errors are speculative until CAS; refresh before reporting validation or replay.
    pub fn begin_successor(&self, successor: Successor) -> Result<PointTxn> {
        if !Arc::ptr_eq(&self.context, &successor.owner) {
            return Err(invalid("successor belongs to another authority"));
        }
        self.points_session(Session {
            read_paths: None,
            immutable_reads: None,
            head: successor.head,
            version: successor.version,
            pending: BTreeMap::new(),
            indexes: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
            work: Work::default(),
        })
    }

    fn points_session(&self, session: Session) -> Result<PointTxn> {
        let revision = session
            .head
            .current
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("revision overflow"))?;
        Ok(PointTxn {
            authority: self.clone(),
            root: session.head.current.state.clone(),
            logical_id: logical_id(&self.context.scope, &session.version, revision)?,
            session,
            revision,
            poisoned: false,
            operations: 0,
        })
    }
}

impl PointTxn {
    /// The exact revision pinned for reads and validation before publication.
    pub fn base_token(&self) -> &Token {
        &self.session.head.current
    }

    /// Stable identity that receipts and projection intents bind before state hashing.
    pub fn logical_id(&self) -> &str {
        &self.logical_id
    }
    /// Candidate logical revision, selected only if publication succeeds.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Resolves a retained source identity in this pinned history.
    pub async fn source_token(&mut self, id: &str, revision: u64) -> Result<Token> {
        let result = async {
            self.ready("source-token")?;
            if let Some(token) = self
                .authority
                .selected_token(revision, &mut self.session)
                .await?
                && token.logical_id == id
            {
                return Ok(token);
            }
            Err(invalid("receipt source is not selected"))
        }
        .await;
        self.poisoned |= result.is_err();
        result
    }

    fn ready(&mut self, key: &str) -> Result<()> {
        if self.poisoned {
            return Err(invalid("poisoned transaction"));
        }
        if self.operations >= 32 {
            return Err(Error::Backpressure("point operation budget"));
        }
        self.operations += 1;
        if key.is_empty() || key.len() > index::MAX_KEY_BYTES {
            return Err(invalid("point key bound"));
        }
        Ok(())
    }

    /// Reads bytes and committed generation; staged writes have no committed generation.
    pub async fn get(&mut self, key: &str) -> Result<Option<(Vec<u8>, Option<u64>)>> {
        Ok(self
            .get_with_expiry(key)
            .await?
            .map(|(value, generation, _)| (value, generation)))
    }

    /// Reads the stored expiry hint without filtering expired values.
    pub async fn get_with_expiry(
        &mut self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, Option<u64>, Option<i64>)>> {
        let result = async {
            self.ready(key)?;
            let cell = self
                .authority
                .cell(&self.root, key, &mut self.session)
                .await?;
            Ok(cell.and_then(|cell| {
                cell.value.map(|value| {
                    (
                        value,
                        (cell.generation != self.revision).then_some(cell.generation),
                        cell.expires_at_ms,
                    )
                })
            }))
        }
        .await;
        self.poisoned |= result.is_err();
        result
    }

    /// Stages one value and changed authenticated paths; performs no publication.
    pub async fn put(&mut self, key: &str, value: Vec<u8>) -> Result<()> {
        self.put_entry(key, value, None).await
    }

    /// Stages a purge-eligibility hint with the value, without changing read visibility.
    pub async fn put_with_expiry(&mut self, key: &str, value: Vec<u8>, expiry: i64) -> Result<()> {
        if expiry <= 0 {
            self.poisoned = true;
            return Err(invalid("expiry must be positive"));
        }
        self.put_entry(key, value, Some(expiry)).await
    }

    async fn put_entry(&mut self, key: &str, value: Vec<u8>, expiry: Option<i64>) -> Result<()> {
        let result = async {
            self.ready(key)?;
            if value.len() > index::MAX_VALUE_BYTES {
                return Err(Error::Backpressure("point value bound"));
            }
            let mut roots = self
                .authority
                .insert(
                    &self.root,
                    key.into(),
                    Cell {
                        generation: self.revision,
                        expires_at_ms: expiry,
                        value: Some(value),
                    },
                    &mut self.session,
                )
                .await?;
            self.root = if roots.len() == 1 {
                roots
                    .pop()
                    .ok_or_else(|| invalid("candidate root absent"))?
            } else {
                index::store_node(
                    &self.authority.context.scope,
                    Node::Branch(roots),
                    &mut self.session.pending,
                    &mut self.session.work,
                )?
            };
            Ok(())
        }
        .await;
        self.poisoned |= result.is_err();
        result
    }

    /// Checks absence in the pinned base; the final exact-version CAS fences it.
    pub async fn assert_absent(&mut self, key: &str) -> Result<()> {
        let result = async {
            self.ready(key)?;
            let base = self.session.head.current.state.clone();
            if self
                .authority
                .value(&base, key, &mut self.session)
                .await?
                .is_some()
            {
                return Err(invalid("point absence precondition"));
            }
            Ok(())
        }
        .await;
        self.poisoned |= result.is_err();
        result
    }

    /// Actual work so far, excluding fixture initialization.
    pub fn work(&self) -> &Work {
        &self.session.work
    }

    /// Publishes this qualification transaction by exact HEAD CAS.
    /// Lost acknowledgments remain ambiguous; this API has no retry receipt.
    /// A token here proves only indexed publication, never production command ACK.
    pub async fn publish(self) -> Result<(Token, Work)> {
        let (result, work) = self.publish_tracked().await;
        Ok((result?, work))
    }

    /// Returns all attempted index work even if publication fails.
    pub async fn publish_tracked(mut self) -> (Result<Token>, Work) {
        let result = self.publish_inner(None).await.map(|(token, _)| token);
        (result, self.session.work)
    }

    /// Publishes with a trusted writer clock sample and reports work even on failure.
    pub async fn publish_tracked_at(mut self, committed_at_ms: i64) -> (Result<Token>, Work) {
        let result = self
            .publish_inner(Some(committed_at_ms))
            .await
            .map(|(token, _)| token);
        (result, self.session.work)
    }

    /// Publishes and returns a consumed continuation only after a successful versioned CAS.
    /// Conflict or ambiguity drops the continuation; recover through a fresh authority read.
    pub async fn publish_successor(self) -> Result<(Token, Work, Successor)> {
        self.publish_successor_inner(None).await
    }

    /// Publishes time evidence in the same conditional HEAD write as the mutation.
    /// Only a trusted writer may supply its clock sample, in Unix milliseconds.
    /// A conflict or ambiguous result never returns time evidence or a continuation.
    pub async fn publish_successor_at(
        self,
        committed_at_ms: i64,
    ) -> Result<(Token, Work, Successor)> {
        self.publish_successor_inner(Some(committed_at_ms)).await
    }

    async fn publish_successor_inner(
        mut self,
        committed_at_ms: Option<i64>,
    ) -> Result<(Token, Work, Successor)> {
        let (token, version) = self.publish_inner(committed_at_ms).await?;
        if version.is_empty() {
            return Err(Error::Ambiguous);
        }
        Ok((
            token,
            self.session.work,
            Successor {
                owner: self.authority.context,
                head: self.session.head,
                version,
            },
        ))
    }

    /// Sizes the exact candidate frame before either HEAD byte check.
    /// The continuation represents a hypothetical commit for subsequent previews.
    /// These previews use synthetic versions and perform no selection writes.
    #[cfg(feature = "test-utils")]
    pub fn preview_framed_fixture(
        &mut self,
        committed_at_ms: i64,
    ) -> Result<(head_frame::Comparison, Successor)> {
        let (token, pending) = self.prepare_revision(Some(committed_at_ms))?;
        let version = format!("preview:{}", token.revision());
        let mut head = self.session.head.clone();
        head.inline.extend(pending);
        head.current = token.clone();
        head.recent.push(token);
        self.authority.validate_head(&head)?;
        let sizes = head_frame::candidate_sizes_fixture(&head)?;
        let continuation = Successor {
            owner: self.authority.context.clone(),
            head,
            version,
        };
        Ok((sizes, continuation))
    }

    fn prepare_revision(
        &mut self,
        committed_at_ms: Option<i64>,
    ) -> Result<(Token, BTreeMap<String, String>)> {
        if self.poisoned {
            return Err(invalid("poisoned transaction"));
        }
        if self.session.pending.is_empty() {
            return Err(invalid("empty point transaction"));
        }
        if self.session.head.recent.len() >= MAX_RECENT {
            return Err(Error::Backpressure("revision tail full; pack before retry"));
        }
        let token = Token {
            scope: self.authority.context.scope.clone(),
            revision: self.revision,
            logical_id: self.logical_id.clone(),
            state: self.root.clone(),
            committed_at_ms,
        };
        let mut reachable = BTreeMap::new();
        self.authority
            .reachable_pending(&token.state, &mut self.session, &mut reachable)?;
        Ok((token, reachable))
    }

    async fn publish_inner(&mut self, committed_at_ms: Option<i64>) -> Result<(Token, String)> {
        let (token, reachable) = self.prepare_revision(committed_at_ms)?;
        self.session.head.inline.extend(reachable);
        self.session.head.current = token.clone();
        self.session.head.recent.push(token.clone());
        let bytes = self.authority.head_bytes(&self.session.head)?;
        self.session.work.put_attempts += 1;
        self.session.work.put_bytes += bytes.len() as u64;
        match self
            .authority
            .context
            .store
            .put(
                HEAD,
                bytes,
                AuthorityWritePrecondition::MatchesVersion(self.session.version.clone()),
            )
            .await
        {
            Ok(WriteResult::Success { version }) => Ok((token, version)),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(Error::Conflict),
            Err(_) => Err(Error::Ambiguous),
        }
    }
}
