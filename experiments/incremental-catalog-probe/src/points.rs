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

impl Authority {
    /// Pins one revision for production-interpreter qualification.
    /// This is not a production catalog write entry point.
    pub async fn begin_points(&self) -> Result<PointTxn> {
        let session = self.pin().await?;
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
                .session
                .head
                .recent
                .iter()
                .find(|t| t.logical_id == id && t.revision == revision)
            {
                return Ok(token.clone());
            }
            for pack in self.session.head.packs.clone() {
                if (pack.first..=pack.last).contains(&revision) {
                    let index = self.authority.pack_index(&pack, &mut self.session).await?;
                    if let Some(token) = index
                        .roots
                        .iter()
                        .find(|t| t.logical_id == id && t.revision == revision)
                    {
                        return Ok(token.clone());
                    }
                }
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
        let result = self.publish_inner().await;
        (result, self.session.work)
    }

    async fn publish_inner(&mut self) -> Result<Token> {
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
        };
        let mut reachable = BTreeMap::new();
        self.authority
            .reachable_pending(&token.state, &mut self.session, &mut reachable)?;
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
            Ok(WriteResult::Success { .. }) => Ok(token),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(Error::Conflict),
            Err(_) => Err(Error::Ambiguous),
        }
    }
}
