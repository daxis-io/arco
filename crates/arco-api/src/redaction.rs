//! Log redaction helpers.
//!
//! Signed URLs contain credentials in query parameters and MUST NOT be logged in full.

/// Returns a copy of a URL with userinfo, fragments, and sensitive query values masked.
///
/// This is intended for log output only.
#[allow(dead_code)]
pub fn redact_url(url: &str) -> String {
    redact_absolute_url(url).unwrap_or_else(|| redact_query_fallback(url))
}

/// Masks URLs and credentials embedded in free-form diagnostic messages.
pub fn redact_diagnostic(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    for line in message.split_inclusive('\n') {
        let credential = credential_start(line);
        let visible = credential.map_or(line, |start| &line[..start]);
        for word in visible.split_inclusive(char::is_whitespace) {
            let Some((before_scheme, _)) = word.split_once("://") else {
                output.push_str(word);
                continue;
            };
            let scheme = before_scheme
                .rsplit(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '+' | '-' | '.'))
                .next()
                .unwrap_or_default();
            let (prefix, rest) = word.split_at(before_scheme.len() - scheme.len());
            let url = rest.trim_end_matches(|c: char| {
                c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | '}' | '>' | ',')
            });
            output.push_str(prefix);
            output.push_str(&redact_absolute_url(url).unwrap_or_else(|| "[REDACTED URL]".into()));
            output.push_str(rest.split_at(url.len()).1);
        }
        if credential.is_some() {
            // Header, quoted, and debug-formatted values can contain spaces.
            output.push_str("[REDACTED]");
            if line.ends_with('\n') {
                output.push('\n');
            }
        }
    }
    output
}

fn credential_start(line: &str) -> Option<usize> {
    let mut cursor = 0;
    for word in line.split_inclusive(char::is_whitespace) {
        let start = cursor;
        cursor += word.len();

        // Let URL redaction handle pairs inside a URL, keeping its public query parameters.
        let fields = word.split_once("://").map_or(word, |(prefix, _)| prefix);
        for (separator, kind) in fields.match_indices([':', '=', ',']) {
            let prefix = line[..start + separator].trim_end();
            let unquoted = prefix.trim_end_matches(['"', '\'']);
            // A quoted key can also appear in a debug-formatted (key, value) pair.
            if kind == "," && prefix.len() == unquoted.len() {
                continue;
            }
            let key = unquoted
                .rsplit(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-'))
                .next()
                .unwrap_or_default();
            if is_sensitive_key(key) {
                return Some(unquoted.len() - key.len());
            }
        }

        let scheme = word
            .trim()
            .trim_start_matches(['"', '\'', '(', '[', '{', '<']);
        if (scheme.eq_ignore_ascii_case("bearer") || scheme.eq_ignore_ascii_case("basic"))
            && line[cursor..]
                .split_whitespace()
                .next()
                .is_some_and(looks_like_auth_token)
        {
            return Some(start);
        }
    }
    None
}

fn looks_like_auth_token(token: &str) -> bool {
    let token = token.trim_matches([
        '"', '\'', '(', ')', '[', ']', '{', '}', '<', '>', ',', ';', '.',
    ]);
    // Outside a named header, require token68 characters and a signal beyond a short word.
    let punctuation = b"-._~+/=";
    token
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || punctuation.contains(&b))
        && (token.len() >= 20
            || token
                .bytes()
                .any(|b| b.is_ascii_digit() || punctuation.contains(&b)))
}

fn redact_absolute_url(url: &str) -> Option<String> {
    let mut parsed = reqwest::Url::parse(url).ok()?;
    let had_userinfo = !parsed.username().is_empty() || parsed.password().is_some();
    if had_userinfo {
        parsed.set_password(None).ok()?;
        parsed.set_username("").ok()?;
    }
    let had_fragment = parsed.fragment().is_some();
    parsed.set_fragment(None);

    let mut changed_query = false;
    let pairs: Vec<_> = parsed
        .query_pairs()
        .map(|(key, value)| {
            let value = if is_sensitive_key(&key) {
                changed_query = true;
                "REDACTED".to_string()
            } else {
                value.into_owned()
            };
            (key.into_owned(), value)
        })
        .collect();
    if changed_query {
        parsed.query_pairs_mut().clear().extend_pairs(pairs);
    }
    Some(if had_userinfo || had_fragment || changed_query {
        parsed.to_string()
    } else {
        url.to_string()
    })
}

fn redact_query_fallback(value: &str) -> String {
    let Some(query_start) = value.find('?') else {
        return value.to_string();
    };

    let prefix = &value[..=query_start];
    let query_and_fragment = &value[query_start + 1..];
    let (query, fragment) = match query_and_fragment.split_once('#') {
        Some((query, fragment)) => (query, Some(fragment)),
        None => (query_and_fragment, None),
    };

    let mut redacted_query = String::new();
    for (index, pair) in query.split('&').enumerate() {
        if index > 0 {
            redacted_query.push('&');
        }

        let Some((key, raw_value)) = pair.split_once('=') else {
            redacted_query.push_str(pair);
            continue;
        };

        redacted_query.push_str(key);
        redacted_query.push('=');
        if is_sensitive_key(key) {
            redacted_query.push_str("REDACTED");
        } else {
            redacted_query.push_str(raw_value);
        }
    }

    fragment.map_or_else(
        || format!("{prefix}{redacted_query}"),
        |fragment| format!("{prefix}{redacted_query}#{fragment}"),
    )
}

fn is_sensitive_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "sig"
            | "signature"
            | "token"
            | "access_token"
            | "refresh_token"
            | "id_token"
            | "api_key"
            | "x-api-key"
            | "password"
            | "passwd"
            | "secret"
            | "client_secret"
            | "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "x-metrics-secret"
            | "x-arco-dispatch-secret"
            | "x-id-token"
            | "x-amz-signature"
            | "x-amz-security-token"
            | "x-amz-credential"
            | "x-goog-signature"
            | "x-goog-credential"
            | "x-ms-signature"
            | "x-ms-credential"
            | "sas"
            | "se"
            | "sp"
            | "sr"
            | "sv"
            | "skoid"
            | "sktid"
            | "skt"
            | "ske"
            | "sks"
            | "skv"
    ) || normalized.starts_with("x-amz-")
        || normalized.starts_with("x-goog-")
        || normalized.starts_with("x-ms-")
}

/// A URL wrapper that redacts sensitive query parameters in `Display`/`Debug`.
#[derive(Clone, Copy)]
#[allow(dead_code)]
pub struct RedactedUrl<'a>(pub &'a str);

impl std::fmt::Display for RedactedUrl<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", redact_url(self.0))
    }
}

impl std::fmt::Debug for RedactedUrl<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", redact_url(self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_redaction_preserves_context_and_masks_urls_and_headers() {
        let diagnostic = concat!(
            "GET url=\"https://user:password-sentinel@storage.example/file?sig=signature-sentinel&expires=5\" ",
            "(s3://bucket/key?access_token=token-sentinel#fragment-sentinel) failed\n",
            "Authorization: Bearer bearer-sentinel\n",
            "x-arco-dispatch-secret: dispatch-sentinel\nretry in 5s"
        );
        let result = redact_diagnostic(diagnostic);
        assert_eq!(
            result,
            concat!(
                "GET url=\"https://storage.example/file?sig=REDACTED&expires=5\" ",
                "(s3://bucket/key?access_token=REDACTED) failed\n[REDACTED]\n[REDACTED]\nretry in 5s"
            )
        );
    }

    #[test]
    fn diagnostic_redaction_recognizes_credentials_instead_of_auth_prose() {
        for prose in [
            "sync compactor static bearer token is not configured",
            "basic authentication is not configured",
        ] {
            assert_eq!(redact_diagnostic(prose), prose);
        }
        for (value, sentinel) in [
            ("Bearer abc.def.ghi", "abc.def.ghi"),
            ("Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
            ("Authorization: Bearer opaque", "opaque"),
            (r#"("authorization", "Bearer opaque")"#, "opaque"),
        ] {
            let redacted = redact_diagnostic(&format!("request failed: {value}"));
            assert!(
                !redacted.contains(sentinel),
                "{value:?} leaked {sentinel:?}"
            );
            assert!(redacted.starts_with("request failed: "));
        }
    }

    #[test]
    fn diagnostic_redaction_masks_sensitive_pairs_outside_urls() {
        for (key, sentinel) in [
            ("X-Amz-Security-Token", "aws-session-sentinel"),
            ("x-api-key", "header-key-sentinel"),
            ("X-Goog-Credential", "gcp-credential-sentinel"),
            ("password", "password-sentinel"),
            ("passwd", "passwd-sentinel"),
            ("token", "token-sentinel"),
            ("access_token", "access-sentinel"),
            ("refresh_token", "refresh-sentinel"),
            ("client_secret", "client-secret-sentinel"),
            ("secret", "secret-sentinel"),
            ("api_key", "api-key-sentinel"),
            ("sas", "sas-sentinel"),
            ("sig", "signature-sentinel"),
        ] {
            for pair in [
                format!("{key}: {sentinel}"),
                format!("{key}={sentinel}"),
                format!(r#"{{"{key}" : "{sentinel}"}}"#),
            ] {
                let redacted = redact_diagnostic(&format!("request failed: {pair}"));
                assert!(!redacted.contains(sentinel), "{pair:?} leaked {sentinel:?}");
                assert!(redacted.starts_with("request failed: "));
            }
        }
        let public = "request failed: token_count=0 some_password_policy=enabled";
        assert_eq!(redact_diagnostic(public), public);
    }

    #[test]
    fn redact_url_redacts_sig_token_signature() {
        let url = "http://localhost/objects/path?expires=123&sig=abc&token=def&signature=ghi";
        let redacted = redact_url(url);
        assert!(redacted.contains("expires=123"));
        assert!(redacted.contains("sig=REDACTED"));
        assert!(redacted.contains("token=REDACTED"));
        assert!(redacted.contains("signature=REDACTED"));
        assert!(!redacted.contains("sig=abc"));
        assert!(!redacted.contains("token=def"));
        assert!(!redacted.contains("signature=ghi"));
    }

    #[test]
    fn redact_url_no_query_is_unchanged() {
        let url = "http://localhost/objects/path";
        assert_eq!(redact_url(url), url);
    }

    #[test]
    fn redacted_url_display_is_redacted() {
        let url = "http://localhost/objects/path?sig=abc";
        let s = RedactedUrl(url).to_string();
        assert_eq!(s, "http://localhost/objects/path?sig=REDACTED");
    }

    #[test]
    fn redact_url_redacts_aws_presign_params() {
        let url = "https://storage.example/object.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIA/20260223/us-east-1/s3/aws4_request&X-Amz-Date=20260223T120000Z&X-Amz-Expires=900&X-Amz-Signature=abc123";
        let redacted = redact_url(url);
        assert!(redacted.contains("X-Amz-Algorithm=REDACTED"));
        assert!(redacted.contains("X-Amz-Credential=REDACTED"));
        assert!(redacted.contains("X-Amz-Date=REDACTED"));
        assert!(redacted.contains("X-Amz-Signature=REDACTED"));
        assert!(!redacted.contains("X-Amz-Signature=abc123"));
    }

    #[test]
    fn redact_url_redacts_google_signed_url_params() {
        let url = "https://storage.googleapis.com/bucket/file.parquet?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=test%40example.iam.gserviceaccount.com%2F20260223%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20260223T120000Z&X-Goog-Expires=900&X-Goog-Signature=deadbeef";
        let redacted = redact_url(url);
        assert!(redacted.contains("X-Goog-Algorithm=REDACTED"));
        assert!(redacted.contains("X-Goog-Credential=REDACTED"));
        assert!(redacted.contains("X-Goog-Date=REDACTED"));
        assert!(redacted.contains("X-Goog-Signature=REDACTED"));
        assert!(!redacted.contains("X-Goog-Signature=deadbeef"));
    }

    #[test]
    fn redact_url_is_case_insensitive_for_sensitive_keys() {
        let url = "http://localhost/objects/path?Token=abc&Signature=def&SIG=ghi";
        let redacted = redact_url(url);
        assert!(redacted.contains("Token=REDACTED"));
        assert!(redacted.contains("Signature=REDACTED"));
        assert!(redacted.contains("SIG=REDACTED"));
        assert!(!redacted.contains("Token=abc"));
        assert!(!redacted.contains("Signature=def"));
        assert!(!redacted.contains("SIG=ghi"));
    }
}
