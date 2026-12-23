//! Cloudflare R2 temporary credentials using local JWT signing.

use arco_core::Redacted;
use base64::{Engine, engine::general_purpose};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    MIN_DURATION_SECONDS, S3TableReadIssueError, S3TableReadIssueRequest, S3TableReadIssuer,
    S3TableReadSession, valid_account_id, valid_s3_directory,
};

/// Cloudflare R2 jurisdiction. Unset uses the standard endpoint.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum R2Jurisdiction {
    /// European Union.
    Eu,
    /// The `FedRAMP` jurisdiction.
    Fedramp,
    /// United States.
    Us,
}

/// Operator-selected R2 account, bucket and jurisdiction.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct R2TableReadTarget {
    /// Cloudflare account ID as 32 hexadecimal digits.
    pub account_id: String,
    /// Exact R2 bucket name.
    pub bucket: String,
    /// Endpoint jurisdiction, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jurisdiction: Option<R2Jurisdiction>,
}

impl R2TableReadTarget {
    fn audience(&self) -> String {
        let jurisdiction = match self.jurisdiction {
            None => "",
            Some(R2Jurisdiction::Eu) => ".eu",
            Some(R2Jurisdiction::Fedramp) => ".fedramp",
            Some(R2Jurisdiction::Us) => ".us",
        };
        format!(
            "{}{jurisdiction}.r2.cloudflarestorage.com",
            self.account_id.to_ascii_lowercase()
        )
    }

    fn valid_prefix(&self, prefix: &str) -> bool {
        prefix
            .strip_suffix('/')
            .is_some_and(|path| valid_s3_directory(&self.bucket, path))
    }

    pub(crate) fn prefix<'a>(&self, url: &'a str) -> Option<&'a str> {
        let (bucket, prefix) = url.strip_prefix("s3://")?.split_once('/')?;
        (valid_account_id(&self.account_id) && bucket == self.bucket && self.valid_prefix(prefix))
            .then_some(prefix)
    }
}

/// Local issuer bound to one operator-configured R2 target and parent token.
#[derive(Debug)]
pub struct R2TableReadIssuer {
    target: R2TableReadTarget,
    parent_access_key_id: Redacted<String>,
    parent_secret_access_key: Redacted<String>,
}

impl R2TableReadIssuer {
    /// Creates a local issuer with explicitly supplied parent credentials.
    ///
    /// # Errors
    ///
    /// Returns an input error if the account, bucket or key pair is invalid.
    pub fn new(
        target: R2TableReadTarget,
        parent_access_key_id: Redacted<String>,
        parent_secret_access_key: Redacted<String>,
    ) -> arco_core::Result<Self> {
        if !valid_account_id(&target.account_id) || !valid_s3_directory(&target.bucket, "table") {
            return Err(arco_core::Error::InvalidInput(
                "invalid UC R2 table READ target".into(),
            ));
        }
        if [&parent_access_key_id, &parent_secret_access_key]
            .iter()
            .any(|value| {
                let value = value.expose_str();
                value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_graphic())
            })
        {
            return Err(arco_core::Error::InvalidInput(
                "UC R2 table READ requires a non-empty parent access key ID and secret".into(),
            ));
        }
        Ok(Self {
            target,
            parent_access_key_id,
            parent_secret_access_key,
        })
    }

    fn sign(
        &self,
        prefix: &str,
        duration_seconds: i32,
        issued_at: i64,
        jwt_id: &str,
    ) -> Result<S3TableReadSession, S3TableReadIssueError> {
        let duration = u64::try_from(duration_seconds).map_err(|_| S3TableReadIssueError)?;
        if !self.target.valid_prefix(prefix)
            || !(MIN_DURATION_SECONDS..=arco_catalog::credential_vending::MAX_CREDENTIAL_TTL_SECS)
                .contains(&duration)
        {
            return Err(S3TableReadIssueError);
        }
        let expiration = issued_at
            .checked_add(i64::from(duration_seconds))
            .ok_or(S3TableReadIssueError)?;
        let expires_at = DateTime::from_timestamp(expiration, 0).ok_or(S3TableReadIssueError)?;
        let access_key_id = self.parent_access_key_id.expose_str();
        let audience = self.target.audience();
        let claims = Claims {
            bucket: &self.target.bucket,
            actions: ["GetObject", "HeadObject", "ListObjectsV2"],
            paths: Paths {
                prefix_paths: [prefix],
                object_paths: &[],
            },
            sub: &self.target.account_id.to_ascii_lowercase(),
            iss: access_key_id,
            aud: &audience,
            iat: issued_at,
            exp: expiration,
            jti: jwt_id,
        };
        let urlsafe = general_purpose::URL_SAFE_NO_PAD;
        let header = urlsafe.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload =
            urlsafe.encode(serde_json::to_vec(&claims).map_err(|_| S3TableReadIssueError)?);
        let signing_input = format!("{header}.{payload}");
        let mut mac =
            Hmac::<Sha256>::new_from_slice(self.parent_secret_access_key.expose_str().as_bytes())
                .map_err(|_| S3TableReadIssueError)?;
        mac.update(signing_input.as_bytes());
        let signature = urlsafe.encode(mac.finalize().into_bytes());
        let jwt = format!("{signing_input}.{signature}");
        Ok(S3TableReadSession {
            access_key_id: self.parent_access_key_id.clone(),
            secret_access_key: hex::encode(Sha256::digest(jwt.as_bytes())).into(),
            session_token: general_purpose::STANDARD
                .encode(format!("jwt/{jwt}"))
                .into(),
            expires_at,
        })
    }
}

#[derive(Serialize)]
struct Claims<'a> {
    bucket: &'a str,
    actions: [&'static str; 3],
    paths: Paths<'a>,
    sub: &'a str,
    iss: &'a str,
    aud: &'a str,
    iat: i64,
    exp: i64,
    jti: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Paths<'a> {
    prefix_paths: [&'a str; 1],
    object_paths: &'a [&'a str],
}

#[async_trait::async_trait]
impl S3TableReadIssuer for R2TableReadIssuer {
    async fn issue(
        &self,
        request: S3TableReadIssueRequest<'_>,
    ) -> Result<S3TableReadSession, S3TableReadIssueError> {
        let S3TableReadIssueRequest::R2 {
            target,
            prefix,
            duration_seconds,
        } = request
        else {
            return Err(S3TableReadIssueError);
        };
        if target != &self.target {
            return Err(S3TableReadIssueError);
        }
        // A JWT ID keeps separate authorizations distinct even within the same second.
        self.sign(
            prefix,
            duration_seconds,
            Utc::now().timestamp(),
            &ulid::Ulid::new().to_string(),
        )
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "synthetic signing fixtures")]
mod tests {
    use super::*;

    const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
    const KEY_ID: &str = "synthetic-vector-parent-id";
    const SECRET: &str = "synthetic-vector-parent-secret";

    fn signer() -> R2TableReadIssuer {
        R2TableReadIssuer::new(
            R2TableReadTarget {
                account_id: ACCOUNT.into(),
                bucket: "example-bucket".into(),
                jurisdiction: Some(R2Jurisdiction::Fedramp),
            },
            KEY_ID.into(),
            SECRET.into(),
        )
        .unwrap()
    }

    #[test]
    fn r2_local_signing_vector_includes_arco_jwt_id() {
        let signer = signer();
        let session = signer
            .sign("tables/a/", 900, 1_800_000_000, "vector-id")
            .unwrap();
        // Independently computed with Python's base64, HMAC and SHA-256.
        assert!(
            session.secret_access_key.expose_str()
                == "3d4bf0746f509a6ba2fe17415a0c60156b346e5743cce854625dde93aadf3182"
        );
        assert!(session.access_key_id.expose_str() == KEY_ID);
        assert_eq!(session.expires_at.timestamp_millis(), 1_800_000_900_000);
        let token = general_purpose::STANDARD
            .decode(session.session_token.expose_str())
            .unwrap();
        assert!(token.starts_with(b"jwt/"));
        let jwt = &token[4..];
        assert!(hex::encode(Sha256::digest(jwt)) == session.secret_access_key.expose_str());

        let another = signer
            .sign("tables/a/", 900, 1_800_000_000, "another-id")
            .unwrap();
        assert!(session.session_token.expose_str() != another.session_token.expose_str());
        let diagnostics = format!("{signer:?} {session:?}");
        for secret in [
            KEY_ID,
            SECRET,
            session.session_token.expose_str(),
            session.secret_access_key.expose_str(),
            std::str::from_utf8(jwt).unwrap(),
        ] {
            assert!(!diagnostics.contains(secret));
        }
    }

    #[test]
    fn r2_us_jurisdiction_uses_us_audience() {
        let mut signer = signer();
        signer.target.jurisdiction = serde_json::from_str(r#""us""#).unwrap();
        assert_eq!(signer.target.jurisdiction, Some(R2Jurisdiction::Us));
        assert_eq!(
            signer.target.audience(),
            format!("{ACCOUNT}.us.r2.cloudflarestorage.com")
        );
    }

    #[tokio::test]
    async fn r2_signer_rejects_foreign_targets_and_unbounded_prefixes() {
        async fn issue(
            signer: &R2TableReadIssuer,
            target: &R2TableReadTarget,
            prefix: &str,
            duration_seconds: i32,
        ) -> Result<S3TableReadSession, S3TableReadIssueError> {
            signer
                .issue(S3TableReadIssueRequest::R2 {
                    target,
                    prefix,
                    duration_seconds,
                })
                .await
        }
        let signer = signer();
        let target = &signer.target;
        for prefix in ["", "/", "tables/a", "tables//a/", "tables/%61/"] {
            assert!(issue(&signer, target, prefix, 900).await.is_err());
        }
        for duration in [0, 899, 3601] {
            assert!(issue(&signer, target, "tables/a/", duration).await.is_err());
        }
        for foreign in [
            R2TableReadTarget {
                account_id: "ffffffffffffffffffffffffffffffff".into(),
                ..target.clone()
            },
            R2TableReadTarget {
                bucket: "other-bucket".into(),
                ..target.clone()
            },
            R2TableReadTarget {
                jurisdiction: None,
                ..target.clone()
            },
        ] {
            assert!(issue(&signer, &foreign, "tables/a/", 900).await.is_err());
        }
        assert!(target.prefix("s3://example-bucket/").is_none());
        assert!(target.prefix("s3://other-bucket/tables/a/").is_none());
        assert!(issue(&signer, target, "tables/a/", 3600).await.is_ok());
    }
}
