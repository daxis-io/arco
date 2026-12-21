//! Read-only frozen selections. Retention and admission belong to the catalog owner.
use super::*;

/// A bounded exact-read session with no publication or retention capability.
pub struct CapturedRevision {
    authority: Authority,
    session: Session,
    encoded: Bytes,
}

impl Authority {
    /// Selects one coherent current HEAD for an externally coordinated capture.
    /// This does not publish a retained root or protect any dependency.
    pub async fn capture_current(&self) -> Result<CapturedRevision> {
        let session = self.pin().await?;
        let encoded = self.head_bytes(&session.head)?;
        Ok(CapturedRevision {
            authority: self.clone(),
            session,
            encoded,
        })
    }

    /// Decodes a frozen selection supplied by a trusted capture-record owner.
    /// The owner must validate provenance, deadline and protection independently.
    pub fn decode_capture(&self, bytes: &[u8]) -> Result<CapturedRevision> {
        if bytes.len() > MAX_HEAD_BYTES {
            return Err(invalid("captured HEAD byte bound"));
        }
        let head = if self.context.framed {
            head_frame::decode_head(bytes)?
        } else {
            serde_json::from_slice(bytes)?
        };
        let encoded = self.head_bytes(&head)?;
        Ok(CapturedRevision {
            authority: self.clone(),
            session: Session {
                read_paths: None,
                head,
                version: String::new(),
                pending: BTreeMap::new(),
                indexes: BTreeMap::new(),
                checkpoints: BTreeMap::new(),
                work: Work::default(),
            },
            encoded,
        })
    }
}

impl CapturedRevision {
    /// Inventories object paths needed to read this current revision under a frozen HEAD.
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
        let mut captured = cold.decode_capture(&self.encoded)?;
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

    /// Returns the exact experimental revision; never a production StateToken.
    pub fn token(&self) -> &Token {
        &self.session.head.current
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
