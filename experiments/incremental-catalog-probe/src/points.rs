//! Qualification transactions over the existing authenticated index.

use super::*;

/// One pinned indexed transaction. No authorization, retry receipt or outbox owner.
/// Discard it after any interpreter error. Storage-operation errors poison it.
pub struct PointTxn {
    authority: Authority,
    session: Session,
    root: Ref,
    revision: u64,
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
            session,
            revision,
            poisoned: false,
            operations: 0,
        })
    }
}

impl PointTxn {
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
                        expires_at_ms: None,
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
    pub async fn publish(mut self) -> Result<(Token, Work)> {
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
            state: self.root,
        };
        let mut reachable = BTreeMap::new();
        self.authority
            .reachable_pending(&token.state, &mut self.session, &mut reachable)?;
        self.session.head.inline.extend(reachable);
        self.session.head.current = token.clone();
        self.session.head.recent.push(token.clone());
        let bytes = self.authority.head_bytes(&self.session.head)?;
        self.session.work.put_attempts += 1;
        match self
            .authority
            .context
            .store
            .put(
                HEAD,
                bytes,
                AuthorityWritePrecondition::MatchesVersion(self.session.version),
            )
            .await
        {
            Ok(WriteResult::Success { .. }) => Ok((token, self.session.work)),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(Error::Conflict),
            Err(_) => Err(Error::Ambiguous),
        }
    }
}
