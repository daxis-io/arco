//! Operator-bound AWS STS sessions for the UC table READ route.

use std::sync::Arc;

use arco_core::Redacted;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

pub(crate) const MIN_DURATION_SECONDS: u64 = 900;
pub(crate) const STS_ISSUANCE_MARGIN: std::time::Duration = std::time::Duration::from_secs(10);

/// Operator assertion that the exact S3 directory belongs exclusively to this table.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3TableReadBinding {
    /// Exact tenant from authenticated request admission.
    pub tenant: String,
    /// Exact workspace from authenticated request admission.
    pub workspace: String,
    /// Stable, registered table UUID.
    pub table_id: Uuid,
    /// Canonical, slash-terminated S3 table directory.
    pub url: String,
    /// Active external location governing the directory in this workspace.
    pub external_location_id: String,
    /// Active AWS storage credential referenced by the external location.
    pub storage_credential_id: String,
    /// Approved IAM role ARN in the AWS commercial partition.
    pub role_arn: String,
    /// AWS STS region.
    pub region: String,
    /// Maximum session lifetime in seconds (900 through 3600).
    pub max_ttl_seconds: u64,
}

impl S3TableReadBinding {
    /// Checks operator configuration before serving requests.
    ///
    /// # Errors
    ///
    /// Returns an input error for invalid scope, role, region, policy or session lifetime.
    pub fn validate(&self) -> arco_core::Result<()> {
        arco_core::ControlPlaneScope::workspace_alias(&self.tenant, &self.workspace)?;
        if self.table_id.is_nil()
            || self.external_location_id.trim().is_empty()
            || self.storage_credential_id.trim().is_empty()
            || !self.url.ends_with('/')
            || session_policy(&self.url).is_none()
            || !valid_role_arn(&self.role_arn)
            || !valid_region(&self.region)
            || !(MIN_DURATION_SECONDS..=arco_catalog::credential_vending::MAX_CREDENTIAL_TTL_SECS)
                .contains(&self.max_ttl_seconds)
        {
            return Err(arco_core::Error::InvalidInput(
                "invalid UC S3 table READ binding".into(),
            ));
        }
        Ok(())
    }
}

fn valid_role_arn(arn: &str) -> bool {
    let Some((account, role)) = arn
        .strip_prefix("arn:aws:iam::")
        .and_then(|rest| rest.split_once(":role/"))
    else {
        return false;
    };
    account.len() == 12
        && account.bytes().all(|b| b.is_ascii_digit())
        && arn.len() <= 2048
        && role.split('/').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+=,.@_-".contains(&b))
        })
}

pub(crate) fn valid_region(region: &str) -> bool {
    let mut parts = region.split('-');
    matches!(
        parts.next(),
        Some("us" | "af" | "ap" | "ca" | "eu" | "il" | "me" | "mx" | "sa")
    ) && parts
        .next()
        .is_some_and(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase()))
        && parts
            .next()
            .is_some_and(|part| part.len() == 1 && part.bytes().all(|b| b.is_ascii_digit()))
        && parts.next().is_none()
}

/// Name suffixes that AWS uses for access point aliases, directory buckets and
/// their access points, and table buckets.
///
/// The AWS bucket naming rules forbid every suffix here except `--xa-s3` for a
/// general-purpose bucket. AWS documents `--xa-s3` only as the access point suffix,
/// so a general-purpose bucket with that ending may exist. It is refused too: the
/// name alone cannot tell the two apart, and this check must fail closed.
pub(crate) const S3_RESERVED_SUFFIXES: [&str; 6] = [
    "-s3alias",
    "--ol-s3",
    ".mrap",
    "--x-s3",
    "--xa-s3",
    "--table-s3",
];

/// Validates the raw URI before the generic governance normalizer can alias it.
/// The supported ASCII subset needs no URI decoding or IAM escaping.
pub(crate) fn s3_directory(uri: &str) -> Option<String> {
    let (bucket, path) = uri.strip_prefix("s3://")?.split_once('/')?;
    let path = path.strip_suffix('/').unwrap_or(path);
    let is_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if !(3..=63).contains(&bucket.len())
        || !bucket.bytes().next().is_some_and(is_alnum)
        || !bucket.bytes().last().is_some_and(is_alnum)
        || !bucket.bytes().all(|b| is_alnum(b) || b == b'-')
        || bucket.starts_with("xn--")
        || bucket.starts_with("sthree-")
        || bucket.starts_with("amzn-s3-demo-")
        || S3_RESERVED_SUFFIXES
            .iter()
            .any(|suffix| bucket.ends_with(suffix))
        || path.split('/').any(|segment| {
            segment.is_empty()
                || matches!(segment, "." | "..")
                || !segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-=".contains(&b))
        })
    {
        return None;
    }
    Some(format!("s3://{bucket}/{path}/"))
}

pub(crate) fn session_policy(url: &str) -> Option<String> {
    if s3_directory(url).as_deref() != Some(url) {
        return None;
    }
    let (bucket, prefix) = url.strip_prefix("s3://")?.split_once('/')?;
    let bucket = format!("arn:aws:s3:::{bucket}");
    let objects = format!("{bucket}/{prefix}*");
    let prefix = format!("{prefix}*");
    // Explicit denies also constrain permissions granted directly to the role session.
    let policy = json!({
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": "s3:GetObject", "Resource": objects},
            {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket,
                "Condition": {"StringLike": {"s3:prefix": prefix}}},
            {"Effect": "Deny", "NotAction": ["s3:GetObject", "s3:ListBucket"], "Resource": "*"},
            {"Effect": "Deny", "Action": "s3:GetObject", "NotResource": objects},
            {"Effect": "Deny", "Action": "s3:ListBucket", "NotResource": bucket},
            {"Effect": "Deny", "Action": "s3:ListBucket", "Resource": bucket,
                "Condition": {"StringNotLike": {"s3:prefix": prefix}}}
        ]
    })
    .to_string();
    (policy.len() <= 2048).then_some(policy)
}

/// Validated binding and issuer installed by the operator.
#[derive(Clone)]
pub struct S3TableReadVending {
    pub(crate) binding: S3TableReadBinding,
    pub(crate) issuer: Arc<dyn S3TableReadIssuer>,
}

impl S3TableReadVending {
    /// Pairs an approved binding with the session issuer.
    ///
    /// # Errors
    ///
    /// Returns an input error when the binding is invalid.
    pub fn new(
        binding: S3TableReadBinding,
        issuer: Arc<dyn S3TableReadIssuer>,
    ) -> arco_core::Result<Self> {
        binding.validate()?;
        Ok(Self { binding, issuer })
    }
}

/// Exact parameters for one STS `AssumeRole` request.
pub struct S3TableReadIssueRequest<'a> {
    /// Validated IAM reader role ARN.
    pub role_arn: &'a str,
    /// Compact inline session policy.
    pub policy: &'a str,
    /// Requested STS duration in whole seconds.
    pub duration_seconds: i32,
}

/// Temporary AWS credentials and the expiration reported by STS.
#[derive(Debug)]
pub struct S3TableReadSession {
    /// Temporary access key ID.
    pub access_key_id: Redacted<String>,
    /// Temporary secret access key.
    pub secret_access_key: Redacted<String>,
    /// Temporary session token.
    pub session_token: Redacted<String>,
    /// Actual provider expiration.
    pub expires_at: DateTime<Utc>,
}

/// Redacted provider failure.
#[derive(Debug)]
pub struct S3TableReadIssueError;

/// STS issuance seam. Each call represents a new session.
#[async_trait::async_trait]
pub trait S3TableReadIssuer: Send + Sync {
    /// Issues a new AWS session or returns an opaque failure.
    async fn issue(
        &self,
        request: S3TableReadIssueRequest<'_>,
    ) -> Result<S3TableReadSession, S3TableReadIssueError>;
}

/// AWS SDK implementation using the service's ambient AWS identity.
#[cfg(feature = "aws")]
pub struct AwsStsTableReadIssuer {
    region: String,
    client: tokio::sync::OnceCell<aws_sdk_sts::Client>,
}

#[cfg(feature = "aws")]
impl AwsStsTableReadIssuer {
    /// Configures the AWS STS issuer for the explicitly configured region.
    #[must_use]
    pub fn new(region: String) -> Self {
        Self {
            region,
            client: tokio::sync::OnceCell::new(),
        }
    }

    async fn client(&self) -> &aws_sdk_sts::Client {
        self.client
            .get_or_init(|| async {
                let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_sdk_sts::config::Region::new(self.region.clone()))
                    .retry_config(aws_sdk_sts::config::retry::RetryConfig::disabled())
                    .timeout_config(
                        aws_sdk_sts::config::timeout::TimeoutConfig::builder()
                            .operation_timeout(STS_ISSUANCE_MARGIN)
                            .build(),
                    )
                    .load()
                    .await;
                let mut sts = aws_sdk_sts::config::Builder::from(&config);
                sts.set_endpoint_url(None);
                aws_sdk_sts::Client::from_conf(sts.build())
            })
            .await
    }
}

#[cfg(feature = "aws")]
#[async_trait::async_trait]
impl S3TableReadIssuer for AwsStsTableReadIssuer {
    async fn issue(
        &self,
        request: S3TableReadIssueRequest<'_>,
    ) -> Result<S3TableReadSession, S3TableReadIssueError> {
        use tracing::instrument::WithSubscriber;

        // SDK trace events include raw HTTP responses and provider errors.
        async {
            let response = self
                .client()
                .await
                .assume_role()
                .role_arn(request.role_arn)
                .role_session_name(format!("arco-uc-read-{}", ulid::Ulid::new()))
                .policy(request.policy)
                .duration_seconds(request.duration_seconds)
                .send()
                .await
                .map_err(|_| S3TableReadIssueError)?;
            let credentials = response.credentials().ok_or(S3TableReadIssueError)?;
            let expiration = credentials.expiration();
            let expires_at = DateTime::from_timestamp(expiration.secs(), expiration.subsec_nanos())
                .ok_or(S3TableReadIssueError)?;
            Ok(S3TableReadSession {
                access_key_id: Redacted::new(credentials.access_key_id().to_owned()),
                secret_access_key: Redacted::new(credentials.secret_access_key().to_owned()),
                session_token: Redacted::new(credentials.session_token().to_owned()),
                expires_at,
            })
        }
        .with_subscriber(tracing::subscriber::NoSubscriber::default())
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(
        clippy::literal_string_with_formatting_args,
        reason = "The literal IAM policy variable is an unsafe input under test"
    )]
    fn rejects_unsafe_or_ambiguous_policy_paths() {
        for uri in [
            "s3://example-bucket/",
            "s3://EXAMPLE-bucket/orders/",
            "s3://example-bucket--x-s3/orders/",
            "s3://example--use2-az1--xa-s3/orders/",
            "s3://example-bucket-s3alias/orders/",
            "s3://example-bucket:443/orders/",
            "s3://user@example-bucket/orders/",
            "s3://example-bucket//orders/",
            "s3://example-bucket/orders/../",
            "s3://example-bucket/orders%2F/",
            "s3://example-bucket/orders%252F/",
            "s3://example-bucket/orders%2A/",
            "s3://example-bucket/order*/",
            "s3://example-bucket/order?/",
            "s3://example-bucket/orders#part/",
            "s3://example-bucket/orders%3F/",
            "s3://example-bucket/orders%24%7Baws:username%7D/",
            "s3://example-bucket/${aws:username}/",
            "s3://example-bucket/orders\\/",
            "s3://example-bucket/orders\n/",
            "gs://example-bucket/orders/",
        ] {
            assert!(s3_directory(uri).is_none(), "{uri}");
        }
        assert_eq!(
            s3_directory("s3://example-bucket/orders/year=2026").as_deref(),
            Some("s3://example-bucket/orders/year=2026/")
        );
        assert!(s3_directory("s3://example-xa-s3/orders/").is_some());
        assert!(session_policy(&format!("s3://example-bucket/{}/", "x".repeat(1024))).is_none());
    }
}
