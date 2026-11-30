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
/// Known gaps include XML element bodies, double-escaped JSON, and multi-word unquoted values.
pub fn redact_diagnostic(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    for line in message.split_inclusive('\n') {
        let content = line.strip_suffix('\n').unwrap_or(line);
        redact_line(content, &mut output);
        output.push_str(&line[content.len()..]);
    }
    output
}

fn redact_line(line: &str, output: &mut String) {
    let mut rest = line;
    while let Some(start) = rest.find(is_word_char) {
        let (prefix, field) = rest.split_at(start);
        output.push_str(prefix);
        let word_len = field.find(|c| !is_word_char(c)).unwrap_or(field.len());
        let (word, tail) = field.split_at(word_len);
        rest = tail;

        if tail.starts_with("://") {
            let end = field.find(is_url_boundary).unwrap_or(field.len());
            let (url, after_url) = field.split_at(end);
            output.push_str(&redact_absolute_url(url).unwrap_or_else(|| "[REDACTED URL]".into()));
            rest = after_url;
            continue;
        }

        let before_word = &line[..line.len() - field.len()];
        let assignment = credential_assignment(before_word, word, tail);
        if matches!(assignment, Some((CredentialField::Remainder, _))) {
            // Authorization and cookies can contain several space-delimited credentials.
            output.push_str("[REDACTED]");
            return;
        }

        let scheme = word
            .rsplit(|c: char| !c.is_ascii_alphanumeric())
            .next()
            .unwrap_or_default();
        let bare_scheme = tail.starts_with(char::is_whitespace) && is_auth_scheme(scheme);
        let authorization_value =
            matches!(assignment, Some((CredentialField::AuthorizationValue, _)));
        let assigned = assignment.is_some();
        if let Some(value) = assignment
            .map(|(_, value)| value)
            .or_else(|| bare_scheme.then_some(tail))
        {
            let value = value.trim_start();
            let (start, mut end) = if assigned {
                assigned_value_span(value)
            } else {
                value_span(value)
            };
            if authorization_value && start == 0 && is_auth_scheme(&value[..end]) {
                let credential = value[end..].trim_start();
                end = value.len() - credential.len() + assigned_value_span(credential).1;
            }
            if assigned || looks_like_auth_token(&value[start..end]) {
                output.push_str(&field[..field.len() - value.len() + start]);
                output.push_str("[REDACTED]");
                rest = &value[end..];
                continue;
            }
        }
        output.push_str(word);
    }
    output.push_str(rest);
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+' | '.')
}

fn is_url_boundary(c: char) -> bool {
    c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ')' | ']' | '}' | '>' | '\\')
}

fn is_auth_scheme(word: &str) -> bool {
    word.eq_ignore_ascii_case("bearer") || word.eq_ignore_ascii_case("basic")
}

fn credential_assignment<'a>(
    before_word: &str,
    key: &str,
    tail: &'a str,
) -> Option<(CredentialField, &'a str)> {
    let unquoted = tail.trim_start_matches(['"', '\'', '\\']);
    let quoted = unquoted.len() != tail.len();
    let after_key = unquoted.trim_start();
    let (separator, mut value) = after_key.split_at_checked(1)?;
    match separator {
        ":" if !quoted => {
            // A bare "token:" in prose can introduce a failure reason, not a field value.
            let after_slash = before_word.ends_with('/');
            let context = before_word.trim_end();
            let prose = !after_slash
                && key.eq_ignore_ascii_case("token")
                && !context.is_empty()
                && !context.ends_with([':', ',', ';', '{', '[', '(']);
            let filesystem_error = after_slash
                && tail.starts_with(": ")
                && before_word
                    .rsplit(|c: char| {
                        c.is_whitespace() || matches!(c, '"' | '\'' | '(' | '[' | '{')
                    })
                    .next()
                    .is_some_and(|path| path.starts_with('/'));
            if prose || filesystem_error {
                let candidate = value.trim_start();
                let (start, end) = value_span(candidate);
                let may_be_reason = prose || (start == 0 && !candidate.starts_with('['));
                if may_be_reason && !looks_like_prose_token(&candidate[start..end]) {
                    return None;
                }
            }
        }
        ":" => {}
        "=" => value = value.strip_prefix('>').unwrap_or(value),
        "," if quoted => {} // A debug-formatted (key, value) pair.
        _ => return None,
    }
    credential_field(key)
        .or_else(|| {
            key.rsplit_once('.')
                .and_then(|(_, segment)| credential_field(segment))
        })
        .map(|field| (field, value))
}

fn assigned_value_span(value: &str) -> (usize, usize) {
    if !value.starts_with('[') {
        return value_span(value);
    }
    // Consume an array after recognizing its key. Mask the rest if the array is malformed.
    let mut stream = serde_json::Deserializer::from_str(value).into_iter::<serde::de::IgnoredAny>();
    let end = match stream.next() {
        Some(Ok(_)) => stream.byte_offset(),
        _ => value.len(),
    };
    (0, end)
}

fn value_span(value: &str) -> (usize, usize) {
    let quoted_value = if value.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
        let ident_end = value
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(value.len());
        value[ident_end..].strip_prefix('(').unwrap_or(value)
    } else {
        value
    };
    for quote in ["\\\"", "\\'", "\"", "'"] {
        if let Some(content) = quoted_value.strip_prefix(quote) {
            let escapes = quote.len() - 1;
            let quote_char = if quote.ends_with('"') { '"' } else { '\'' };
            let end = content
                .match_indices(quote_char)
                .find_map(|(index, _)| {
                    let backslashes = content[..index]
                        .bytes()
                        .rev()
                        .take_while(|&b| b == b'\\')
                        .count();
                    // Debug adds one escape to the quote and doubles the original escapes.
                    let is_closing = if escapes == 0 {
                        backslashes % 2 == 0
                    } else {
                        backslashes % 4 == 1
                    };
                    is_closing.then(|| index - escapes)
                })
                .unwrap_or(content.len());
            let start = value.len() - quoted_value.len() + quote.len();
            return (start, start + end);
        }
    }
    let end = value
        .find(|c| c != '\\' && (is_url_boundary(c) || matches!(c, ';' | '&')))
        .unwrap_or(value.len());
    let end = if value[end..].starts_with(['"', '\'']) {
        value[..end].trim_end_matches('\\').len()
    } else {
        end
    };
    (0, end)
}

fn looks_like_auth_token(token: &str) -> bool {
    let token = token.trim_end_matches('.');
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

fn looks_like_prose_token(token: &str) -> bool {
    let mut segments = token.split('.');
    (segments.clone().count() == 3
        && segments.all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        }))
        || (token.len() >= 20
            && looks_like_auth_token(token)
            && token
                .bytes()
                .any(|b| b.is_ascii_digit() || b.is_ascii_punctuation()))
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
            let value = if is_sensitive_query_key(&key) {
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
        if is_sensitive_query_key(key) {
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

enum CredentialField {
    Remainder,
    AuthorizationValue,
    Value,
}

fn credential_field(name: &str) -> Option<CredentialField> {
    let normalized: String = name
        .chars()
        .filter(|c| !matches!(c, '_' | '-'))
        .map(|c| c.to_ascii_lowercase())
        .collect();
    let field = match normalized.as_str() {
        "authorization" | "proxyauthorization" | "cookie" | "setcookie" => {
            CredentialField::Remainder
        }
        "xmscopysourceauthorization" | "xmsauthorizationauxiliary" => {
            CredentialField::AuthorizationValue
        }
        "sig"
        | "signature"
        | "sas"
        | "sastoken"
        | "token"
        | "accesstoken"
        | "refreshtoken"
        | "sessiontoken"
        | "idtoken"
        | "tasktoken"
        | "controltoken"
        | "apitoken"
        | "staticbearertoken"
        | "compactoridtoken"
        | "bearertoken"
        | "authtoken"
        | "apikey"
        | "password"
        | "passwd"
        | "secret"
        | "metricssecret"
        | "arcojwtsecret"
        | "arcotasktokensecret"
        | "clientsecret"
        | "passphrase"
        | "privatekey"
        | "claimkey"
        | "actorhmackey"
        | "cursorkey"
        | "secretmaterialref"
        | "encryptedpayload"
        | "secretaccesskey"
        | "awssecretaccesskey"
        | "awssessiontoken"
        | "accountkey"
        | "sharedaccesskey"
        | "hs256secret"
        | "xapikey"
        | "xmetricssecret"
        | "xarcodispatchsecret"
        | "xidtoken"
        | "xamzsignature"
        | "xamzsecuritytoken"
        | "xamzcredential"
        | "xgoogsignature"
        | "xgoogcredential"
        | "xgoogapikey"
        | "xmssignature"
        | "xmscredential" => CredentialField::Value,
        _ if ["secret", "password", "passwd"]
            .iter()
            .any(|&suffix| normalized.ends_with(suffix))
            || (name
                .get(..5)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ARCO_"))
                && ["token", "key", "bearer", "b64", "base64"]
                    .iter()
                    .any(|&suffix| normalized.ends_with(suffix))) =>
        {
            CredentialField::Value
        }
        _ => return None,
    };
    Some(field)
}

fn is_sensitive_query_key(key: &str) -> bool {
    if credential_field(key).is_some() {
        return true;
    }
    let key = key.to_ascii_lowercase();
    matches!(
        key.as_str(),
        "se" | "sp" | "sr" | "sv" | "skoid" | "sktid" | "skt" | "ske" | "sks" | "skv"
    ) || key.starts_with("x-amz-")
        || key.starts_with("x-goog-")
        || key.starts_with("x-ms-")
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
                "(s3://bucket/key?access_token=REDACTED) failed\n[REDACTED]\nx-arco-dispatch-secret: [REDACTED]\nretry in 5s"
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
    fn diagnostic_redaction_resumes_after_urls_and_handles_escaped_quotes() {
        for (diagnostic, sentinel, visible) in [
            (
                r#"{"url":"https://x/p","authorization":"Bearer ya29.abc"}"#,
                "ya29.abc",
                "https://x/p",
            ),
            (
                r#"{\"authorization\":\"Bearer ya29.xyz\"}"#,
                "ya29.xyz",
                "[REDACTED]",
            ),
            (
                r#"{\"client_secret\":\"escaped-secret-sentinel\",\"status\":401}"#,
                "escaped-secret-sentinel",
                r#"\"status\":401"#,
            ),
            (
                r#"{"url":"https://x/p?sig=url-secret","error":"Bearer ya29.def"}"#,
                "ya29.def",
                "https://x/p?sig=REDACTED",
            ),
        ] {
            let redacted = redact_diagnostic(diagnostic);
            assert!(!redacted.contains(sentinel), "diagnostic leaked {sentinel}");
            assert!(redacted.contains(visible), "missing context {visible}");
        }
    }

    #[test]
    fn diagnostic_redaction_keeps_compactor_reasons_and_provider_request_ids() {
        let reason = r#"{"error":"invalid token: InvalidAudience"}"#;
        assert_eq!(redact_diagnostic(reason), reason);
        let provider = "x-amz-request-id: abc123, x-goog-request-id=def456, x-ms-request-id=ghi789";
        assert_eq!(redact_diagnostic(provider), provider);
        let diagnostic = r#"x-amz-security-token=aws-sentinel; x-goog-api-key: "google sentinel"; x-ms-copy-source-authorization: Bearer azure-sentinel request_id=123"#;
        assert_eq!(
            redact_diagnostic(diagnostic),
            r#"x-amz-security-token=[REDACTED]; x-goog-api-key: "[REDACTED]"; x-ms-copy-source-authorization: [REDACTED] request_id=123"#
        );
    }

    #[test]
    fn diagnostic_redaction_normalizes_explicit_names_without_masking_arco_tokens() {
        for key in [
            "accessToken",
            "clientSecret",
            "refreshToken",
            "sessionToken",
            "apiKey",
            "privateKey",
            "SecretAccessKey",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "accountKey",
            "sharedAccessKey",
            "taskToken",
            "hs256Secret",
            "claimKey",
            "claim_key",
            "controlToken",
            "control_token",
            "api_token",
            "metrics_secret",
            "static_bearer_token",
            "compactor_id_token",
            "actor_hmac_key",
            "cursor_key",
            "secret_material_ref",
            "encrypted_payload",
            "sas_token",
            "bearer_token",
            "auth_token",
            "passphrase",
            "ARCO_JWT_SECRET",
            "ARCO_TASK_TOKEN_SECRET",
            "provider-secret",
            "databasePassword",
            "legacy_passwd",
        ] {
            let input = format!(r#"{{"{key}":"camel-case-sentinel","status":401}}"#);
            let expected = format!(r#"{{"{key}":"[REDACTED]","status":401}}"#);
            assert_eq!(redact_diagnostic(&input), expected, "failed to mask {key}");
        }
        let input =
            r#"{"fencing_token":"f1","read_token":"r2","page_token":"p3","readToken":"r4"}"#;
        assert_eq!(redact_diagnostic(input), input);
    }

    #[test]
    fn diagnostic_redaction_masks_dotted_credential_keys() {
        for key in [
            "gcs.oauth2.token",
            "s3.secret-access-key",
            "s3.session-token",
            "adls.sas-token",
            "db.password",
            "spring.datasource.password",
        ] {
            for input in [
                format!(r#"{{"{key}":"ya29.abc","status":401}}"#),
                format!(r#""{key}": "ya29.abc""#),
            ] {
                assert_eq!(
                    redact_diagnostic(&input),
                    input.replace("ya29.abc", "[REDACTED]"),
                    "failed to mask {key}"
                );
            }
        }
    }

    #[test]
    fn diagnostic_redaction_masks_hash_rockets_and_claim_key_bytes() {
        assert_eq!(
            redact_diagnostic(r#"password => "hash-rocket-sentinel", status=401"#),
            r#"password => "[REDACTED]", status=401"#
        );
        assert_eq!(
            redact_diagnostic(r#"{"claimKey":[67,68,69],"status":401}"#),
            r#"{"claimKey":[REDACTED],"status":401}"#
        );
    }

    #[test]
    fn diagnostic_redaction_masks_token_shaped_values_in_prose() {
        for token in [
            "eyJhbGciOiJub25lIn0.e30.abc",
            "abc.def.ghi",
            "a-long-opaque-credential-1",
        ] {
            assert_eq!(
                redact_diagnostic(&format!("rejected token: {token}")),
                "rejected token: [REDACTED]"
            );
        }
    }

    #[test]
    fn diagnostic_redaction_bounds_array_lookahead() {
        assert_eq!(value_span("[1, 2, 3]"), (0, 2));
        for pattern in ["Bearer [", "rejected token: ["] {
            let input = pattern.repeat((2 * 1024 * 1024) / pattern.len());
            let start = std::time::Instant::now();
            let redacted = redact_diagnostic(&input);
            assert!(
                redacted == input,
                "{pattern:?} changed without a credential"
            );
            assert!(
                start.elapsed() < std::time::Duration::from_secs(15),
                "{pattern:?} took {:?}",
                start.elapsed()
            );
        }
    }

    #[test]
    fn diagnostic_redaction_masks_quoted_values_in_debug_wrappers() {
        for (input, expected) in [
            (
                r#"secret: Some("wrapper-sentinel")"#,
                r#"secret: Some("[REDACTED]")"#,
            ),
            (
                "password: Wrapper('quoted sentinel')",
                "password: Wrapper('[REDACTED]')",
            ),
            (
                r#"secret: Some(\"escaped-wrapper-sentinel\")"#,
                r#"secret: Some(\"[REDACTED]\")"#,
            ),
        ] {
            assert_eq!(redact_diagnostic(input), expected);
        }
    }

    #[test]
    fn diagnostic_redaction_preserves_jwt_error_displays() -> Result<(), &'static str> {
        use jsonwebtoken::errors::{Error, ErrorKind};

        let Err(utf8_error) = String::from_utf8(vec![u8::MAX]) else {
            return Err("expected an invalid UTF-8 fixture");
        };
        let json_error = <serde_json::Error as serde::de::Error>::custom("expected a claim");
        for kind in [
            ErrorKind::InvalidToken,
            ErrorKind::InvalidSignature,
            ErrorKind::InvalidEcdsaKey,
            ErrorKind::InvalidEddsaKey,
            ErrorKind::InvalidRsaKey("unexpected modulus".into()),
            ErrorKind::RsaFailedSigning,
            ErrorKind::Signing("invalid format".into()),
            ErrorKind::InvalidAlgorithmName,
            ErrorKind::InvalidKeyFormat,
            ErrorKind::MissingRequiredClaim("sub".into()),
            ErrorKind::InvalidClaimFormat("exp".into()),
            ErrorKind::ExpiredSignature,
            ErrorKind::InvalidIssuer,
            ErrorKind::InvalidAudience,
            ErrorKind::InvalidSubject,
            ErrorKind::ImmatureSignature,
            ErrorKind::InvalidAlgorithm,
            ErrorKind::MissingAlgorithm,
            ErrorKind::Base64(base64::DecodeError::InvalidLength(3)),
            ErrorKind::Json(json_error.into()),
            ErrorKind::Utf8(utf8_error),
            ErrorKind::Provider("provider unavailable".into()),
        ] {
            let input = format!("invalid token: {}", Error::from(kind));
            assert_eq!(redact_diagnostic(&input), input);
        }
        Ok(())
    }

    #[test]
    fn diagnostic_redaction_preserves_filesystem_path_errors() {
        let input = "/etc/arco/jwt_secret: No such file or directory";
        assert_eq!(redact_diagnostic(input), input);
    }

    #[test]
    fn diagnostic_redaction_masks_credentials_in_path_like_keys() {
        for (input, expected) in [
            ("path/secret=abc", "path/secret=[REDACTED]"),
            ("a/password: x", "a/password: [REDACTED]"),
            ("/token=eyJhbGciOiJub25lIn0.e30.abc", "/token=[REDACTED]"),
            (
                r#"{"/run/secrets/token":"eyJhbGciOiJub25lIn0.e30.abc"}"#,
                r#"{"/run/secrets/token":"[REDACTED]"}"#,
            ),
            (
                "/x/token: eyJhbGciOiJub25lIn0.e30.abc",
                "/x/token: [REDACTED]",
            ),
            ("/x/token:abc", "/x/token:[REDACTED]"),
            (r#"/x/token: ["a","b"]"#, "/x/token: [REDACTED]"),
        ] {
            assert_eq!(redact_diagnostic(input), expected);
        }
    }

    #[test]
    fn diagnostic_redaction_masks_complete_assigned_arrays() {
        for input in [
            r#"{"secret":["array-sentinel-a","array-sentinel-b"],"status":401}"#,
            r#"{"secret":["closing ] bracket",["nested-sentinel"],"last-sentinel"],"status":401}"#,
        ] {
            assert_eq!(
                redact_diagnostic(input),
                r#"{"secret":[REDACTED],"status":401}"#
            );
        }
        assert_eq!(
            redact_diagnostic(r#"secret=["unterminated-sentinel""#),
            "secret=[REDACTED]"
        );
    }

    #[test]
    fn diagnostic_redaction_masks_arco_credential_environment_names() {
        for key in [
            "ARCO_API_TOKEN",
            "ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN",
            "ARCO_AUDIT_ACTOR_HMAC_KEY",
            "ARCO_CATALOG_CONTROL_V1_CURSOR_KEY",
            "ARCO_PULL_BEARER",
            "ARCO_TENANT_SECRET_B64",
            "ARCO_TENANT_SECRET_BASE64",
        ] {
            let input = format!("{key}=environment-sentinel");
            assert_eq!(redact_diagnostic(&input), format!("{key}=[REDACTED]"));
        }
        let input = "ARCO_PUBLIC_KEY_PEM=public.pem ARCO_KEY_FINGERPRINT_CUTOFF=42";
        assert_eq!(redact_diagnostic(input), input);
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
