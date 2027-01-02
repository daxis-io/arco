/// Masks URLs and credentials embedded in free-form diagnostic messages.
/// Known gaps include XML element bodies, double-escaped JSON, and multi-word unquoted values.
pub(super) fn redact_diagnostic(
    message: &str,
    redact_absolute_url: fn(&str) -> Option<String>,
) -> String {
    let mut output = String::with_capacity(message.len());
    for line in message.split_inclusive('\n') {
        let content = line.strip_suffix('\n').unwrap_or(line);
        redact_line(content, &mut output, redact_absolute_url);
        output.push_str(&line[content.len()..]);
    }
    output
}

fn redact_line(line: &str, output: &mut String, redact_absolute_url: fn(&str) -> Option<String>) {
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

pub(super) fn value_span(value: &str) -> (usize, usize) {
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

pub(super) enum CredentialField {
    Remainder,
    AuthorizationValue,
    Value,
}

pub(super) fn credential_field(name: &str) -> Option<CredentialField> {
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
