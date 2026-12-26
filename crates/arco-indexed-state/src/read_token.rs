//! Signed read tokens (section 9 of the format). They grant no permission.

use std::collections::BTreeSet;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use super::*;

const PREFIX: &str = "arcoread1.";
const MAX_TOKEN: usize = 1_024;
const MAX_KEYS: usize = 4;

/// The authenticated content of a read token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadClaims {
    allocation: uuid::Uuid,
    incarnation: u64,
    revision: u64,
    commit_id: String,
    expires_at_ms: i64,
}

impl ReadClaims {
    /// The revision that the token names.
    pub fn revision(&self) -> u64 {
        self.revision
    }
    /// First time, in Unix milliseconds, at which the token is refused.
    pub fn expires_at_ms(&self) -> i64 {
        self.expires_at_ms
    }
}

/// Evidence that the clock of this server is within the declared bound.
///
/// Section 9 of the format requires it before a token is issued or history is
/// trimmed. Nothing outside the tests of this crate can make one yet, so neither
/// can happen before the check exists.
#[derive(Clone, Copy, Debug)]
pub struct ClockEvidence(());

impl ClockEvidence {
    #[cfg(test)]
    pub(crate) fn assumed() -> Self {
        Self(())
    }
}

/// Server keys for read tokens. They are configuration and are never stored.
pub struct TokenKeys {
    keys: Vec<Vec<u8>>,
}

impl std::fmt::Debug for TokenKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TokenKeys({})", self.keys.len())
    }
}

impl TokenKeys {
    /// Signs with `current`. A `previous` key never signs, but its tokens are accepted.
    /// In the first step of a rotation the next key also belongs there.
    ///
    /// # Errors
    /// Refuses more than four keys in total, a key shorter than 32 bytes, or the
    /// same key twice.
    pub fn new(current: Vec<u8>, previous: Vec<Vec<u8>>) -> Result<Self> {
        let mut keys = vec![current];
        keys.extend(previous);
        let distinct: BTreeSet<_> = keys.iter().collect();
        if keys.len() > MAX_KEYS
            || distinct.len() != keys.len()
            || keys.iter().any(|key| key.len() < 32)
        {
            return Err(invalid("read token keys"));
        }
        Ok(Self { keys })
    }

    fn mac(key: &[u8], scope: &str, payload: &[u8]) -> Result<Hmac<Sha256>> {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(key).map_err(|_| invalid("read token keys"))?;
        format::digest_input("read-token", scope, payload, |part| mac.update(part));
        Ok(mac)
    }

    fn seal(&self, scope: &str, claims: &ReadClaims) -> Result<String> {
        let payload = encode(claims)?;
        let key = self
            .keys
            .first()
            .ok_or_else(|| invalid("read token keys"))?;
        let tag = Self::mac(key, scope, &payload)?.finalize().into_bytes();
        Ok(format!(
            "{PREFIX}{}.{}",
            URL_SAFE_NO_PAD.encode(payload),
            URL_SAFE_NO_PAD.encode(tag)
        ))
    }

    fn open(&self, scope: &str, token: &str) -> Result<ReadClaims> {
        if token.len() > MAX_TOKEN {
            return Err(invalid("read token"));
        }
        let Some(rest) = token.strip_prefix(PREFIX) else {
            return Err(if token.starts_with("arcoread") {
                Error::Unsupported("read token version")
            } else {
                invalid("read token")
            });
        };
        let decode = |part: &str| {
            URL_SAFE_NO_PAD
                .decode(part)
                .map_err(|_| invalid("read token"))
        };
        let (payload, tag) = rest.split_once('.').ok_or_else(|| invalid("read token"))?;
        let (payload, tag) = (decode(payload)?, decode(tag)?);
        for key in &self.keys {
            // The comparison takes the same time for every wrong tag.
            if Self::mac(key, scope, &payload)?.verify_slice(&tag).is_ok() {
                return format::canonical(&payload);
            }
        }
        Err(invalid("read token"))
    }
}

impl Authority {
    fn token_keys(&self) -> Result<&TokenKeys> {
        self.token_keys
            .as_deref()
            .ok_or_else(|| invalid("no read token key is configured"))
    }

    /// Issues a token for the current revision or an older readable one.
    ///
    /// The clock is sampled before HEAD is pinned. Trimming relies on this: a
    /// token for the current revision is older than the revision after it.
    pub async fn issue_read_token(
        &self,
        _clock: &ClockEvidence,
        revision: Option<u64>,
    ) -> Result<(String, Work)> {
        self.issue_at(now_ms()?, revision).await
    }

    pub(super) async fn issue_at(&self, now: i64, revision: Option<u64>) -> Result<(String, Work)> {
        let keys = self.token_keys()?;
        let mut session = self.pin().await?;
        let head = &session.head.metadata;
        let retention = i64::try_from(head.history.retention_ms).unwrap_or(i64::MAX);
        let allocation = head.allocation;
        let current = head.current.clone();
        let revision = revision.unwrap_or(current.revision);
        let (root, from) = if revision == current.revision {
            (current, now)
        } else {
            let root = self.root_at(revision, Need::Root, &mut session).await?;
            let next = self.root_at(revision + 1, Need::Root, &mut session).await?;
            (root, next.committed_at_ms)
        };
        let claims = ReadClaims {
            allocation: allocation.id,
            incarnation: allocation.incarnation,
            revision,
            commit_id: root.commit_id,
            expires_at_ms: from.saturating_add(retention),
        };
        if claims.expires_at_ms <= now {
            return Err(Error::Expired);
        }
        Ok((keys.seal(self.scope(), &claims)?, session.work))
    }

    /// Checks a client token and finds its revision, wherever that is stored.
    /// The caller authorizes the read separately. Nothing is written.
    pub async fn open_read_token(&self, token: &str) -> Result<(Token, ReadClaims, Work)> {
        self.open_with(token, now_ms).await
    }

    /// The clock is sampled after HEAD is pinned.
    pub(super) async fn open_with(
        &self,
        token: &str,
        clock: impl FnOnce() -> Result<i64> + Send,
    ) -> Result<(Token, ReadClaims, Work)> {
        let claims = self.token_keys()?.open(self.scope(), token)?;
        // Pinning compares HEAD with the same expected allocation.
        if Allocation::new(claims.allocation, claims.incarnation) != self.context.allocation {
            return Err(Error::OtherAllocation);
        }
        let mut session = self.pin().await?;
        if claims.expires_at_ms <= clock()? {
            return Err(Error::Expired);
        }
        let root = self
            .root_at(claims.revision, Need::Root, &mut session)
            .await?;
        if root.commit_id != claims.commit_id {
            return Err(invalid("read token names another commit"));
        }
        Ok((self.token(root), claims, session.work))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const SCOPE: &str = "tenant=acme/metastore=main";

    fn claims() -> ReadClaims {
        ReadClaims {
            allocation: FIXTURE_ALLOCATION.id,
            incarnation: 1,
            revision: 0,
            commit_id: "656336046d3e5f0b940fef0ec67ee4bf230e96ce46c18651cfa4989e01d90993".into(),
            expires_at_ms: 1_768_592_000_000,
        }
    }

    #[test]
    fn the_tag_of_the_specification_example_is_reproduced() {
        let keys = TokenKeys::new((0..32).collect(), Vec::new()).unwrap();
        let token = keys.seal(SCOPE, &claims()).unwrap();
        assert!(token.ends_with(".awQRzYswWe2Q4io6UyjRu3jnBVFwusnGZ6D1EV-0ivA"));
        assert_eq!(keys.open(SCOPE, &token).unwrap(), claims());
    }

    #[test]
    fn keys_rotate_and_every_forgery_is_refused() {
        let old = TokenKeys::new(vec![1; 32], Vec::new()).unwrap();
        let both = TokenKeys::new(vec![2; 32], vec![vec![1; 32]]).unwrap();
        let new = TokenKeys::new(vec![2; 32], Vec::new()).unwrap();
        let token = old.seal(SCOPE, &claims()).unwrap();
        assert!(both.open(SCOPE, &token).is_ok());
        assert!(new.open(SCOPE, &token).is_err());
        assert!(old.open("tenant=other/metastore=main", &token).is_err());
        for at in PREFIX.len()..token.len() {
            let mut forged = token.clone().into_bytes();
            forged[at] = if forged[at] == b'A' { b'B' } else { b'A' };
            let forged = String::from_utf8(forged).unwrap();
            assert!(old.open(SCOPE, &forged).is_err(), "{at}");
        }
        assert!(matches!(
            old.open(SCOPE, &token.replacen('1', "2", 1)),
            Err(Error::Unsupported(_))
        ));
        assert!(TokenKeys::new(vec![1; 31], Vec::new()).is_err());
        assert!(TokenKeys::new(Vec::new(), Vec::new()).is_err());
        assert!(TokenKeys::new(vec![2; 32], vec![vec![1; 31]]).is_err());
        let distinct = |last: u8| (3..=last).map(|key| vec![key; 32]).collect();
        assert!(TokenKeys::new(vec![2; 32], distinct(5)).is_ok());
        assert!(TokenKeys::new(vec![2; 32], distinct(6)).is_err());
        assert!(TokenKeys::new(vec![2; 32], vec![vec![2; 32]]).is_err());
        assert!(TokenKeys::new(vec![2; 32], vec![vec![1; 32]; 2]).is_err());
        assert_eq!(format!("{both:?}"), "TokenKeys(2)");
    }
}
