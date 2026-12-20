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
