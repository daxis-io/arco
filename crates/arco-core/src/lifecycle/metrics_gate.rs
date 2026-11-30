//! The `ARCO_METRICS_SECRET` gate for `/metrics` on the operations listener.

use std::fmt;

use http::{HeaderMap, header};

use crate::observability::Redacted;

/// Environment variable holding the shared `/metrics` secret.
const METRICS_SECRET_ENV: &str = "ARCO_METRICS_SECRET";

/// Trims a configured `/metrics` secret; blank means no gate. The secret is
/// kept `Redacted`, so it never reaches `Debug` or `Display` output.
#[must_use]
fn normalize_metrics_secret(secret: Option<&str>) -> Option<Redacted<String>> {
    secret
        .map(str::trim)
        .filter(|secret| !secret.is_empty())
        .map(|secret| Redacted::new(secret.to_string()))
}

/// Whether `headers` carry `secret` as `X-Metrics-Secret: <secret>` or
/// `Authorization: Bearer <secret>`, compared in constant time.
///
/// These are the semantics of the `arco-api` `/metrics` gate.
#[must_use]
fn metrics_request_authorized(headers: &HeaderMap, secret: &str) -> bool {
    let matches_custom = headers
        .get("X-Metrics-Secret")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| constant_time_eq(value.as_bytes(), secret.as_bytes()));
    let matches_bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token.trim())
        .filter(|token| !token.is_empty())
        .is_some_and(|token| constant_time_eq(token.as_bytes(), secret.as_bytes()));
    matches_custom || matches_bearer
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let max_len = left.len().max(right.len());
    let mut diff = left.len() ^ right.len();
    for index in 0..max_len {
        let left_byte = *left.get(index).unwrap_or(&0);
        let right_byte = *right.get(index).unwrap_or(&0);
        diff |= usize::from(left_byte ^ right_byte);
    }
    diff == 0
}

/// The `ARCO_METRICS_SECRET` gate for `/metrics`: open when no secret is set.
#[derive(Clone, Default)]
pub struct MetricsGate {
    secret: Option<Redacted<String>>,
}

impl fmt::Debug for MetricsGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsGate")
            .field("enabled", &self.secret.is_some())
            .finish()
    }
}

impl MetricsGate {
    /// A gate for `secret`; blank or `None` leaves `/metrics` open.
    #[must_use]
    pub fn new(secret: Option<&str>) -> Self {
        Self {
            secret: normalize_metrics_secret(secret),
        }
    }

    /// A gate for `ARCO_METRICS_SECRET`.
    #[must_use]
    pub fn from_env() -> Self {
        Self::new(std::env::var(METRICS_SECRET_ENV).ok().as_deref())
    }

    /// Whether a secret is configured.
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        self.secret.is_some()
    }

    /// Whether a request with `headers` may read `/metrics`. The secret is
    /// exposed only for the constant-time comparison.
    #[must_use]
    pub fn allows(&self, headers: &HeaderMap) -> bool {
        self.secret
            .as_ref()
            .is_none_or(|secret| metrics_request_authorized(headers, secret.expose_str()))
    }
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    #[test]
    fn metrics_gate_is_open_without_a_secret() {
        assert!(!MetricsGate::new(None).is_enabled());
        assert!(!MetricsGate::new(Some("   ")).is_enabled());
        assert!(MetricsGate::new(None).allows(&HeaderMap::new()));
    }

    #[test]
    fn metrics_gate_accepts_either_documented_header() {
        let gate = MetricsGate::new(Some(" s3cret "));
        assert!(gate.is_enabled());
        assert!(!gate.allows(&HeaderMap::new()));

        let mut custom = HeaderMap::new();
        custom.insert("X-Metrics-Secret", HeaderValue::from_static("s3cret"));
        assert!(gate.allows(&custom));

        let mut bearer = HeaderMap::new();
        bearer.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer s3cret"),
        );
        assert!(gate.allows(&bearer));

        let mut wrong = HeaderMap::new();
        wrong.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer nope"),
        );
        assert!(!gate.allows(&wrong));
        assert!(!format!("{gate:?}").contains("s3cret"));
    }
}
