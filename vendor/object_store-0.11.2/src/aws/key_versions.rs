// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Arco-only bounded, single-page ListObjectVersions observation of one exact key.
//!
//! This is deliberately not a general listing API. The request is fixed to one
//! unsigned-payload GET with `prefix` set to the key, no delimiter, no markers
//! and the fixed bounds below. The response parser is strict about every field it
//! relies on: a missing, duplicated or inconsistent known field is reported as
//! malformed. Well-formed optional fields it does not use, including unknown
//! elements, are skipped without effect on the verdict. A nonempty continuation
//! marker on a page that claims to be complete is a contradiction and is malformed.

use quick_xml::events as xml_events;
use quick_xml::name::QName;
use quick_xml::Reader;

/// Fixed `max-keys` sent with the request and required in the response.
pub const KEY_VERSIONS_MAX_KEYS: usize = 32;

/// Largest response body that is read; anything longer is refused unread.
pub const KEY_VERSIONS_MAX_BODY_BYTES: usize = 256 * 1024;

/// Kind of one listed entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyVersionKind {
    /// A `Version` element.
    Version,
    /// A `DeleteMarker` element.
    DeleteMarker,
}

/// One `Version` or `DeleteMarker` entry in provider order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyVersionEntry {
    /// Whether this is a data version or a delete marker.
    pub kind: KeyVersionKind,
    /// The decoded object key. Always begins with the requested key.
    pub key: String,
    /// The provider version identifier, if the element carried one.
    pub version_id: Option<String>,
    /// The provider's `IsLatest` flag, if the element carried one.
    pub is_latest: Option<bool>,
}

/// A validated single page of version history for keys beginning with one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyVersionsPage {
    /// Entries in provider document order. Keys are non-decreasing.
    pub entries: Vec<KeyVersionEntry>,
    /// The provider's `IsTruncated` flag. More entries may exist.
    pub truncated: bool,
}

/// Why a bounded version observation produced no page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyVersionsError {
    /// The client cannot sign this request.
    Unsupported,
    /// HTTP 401 or 403.
    Unauthorized,
    /// Any other non-200 status, including redirects (never followed).
    Status(u16),
    /// The request failed or the body could not be read in full.
    Transport,
    /// The body exceeded [`KEY_VERSIONS_MAX_BODY_BYTES`].
    TooLarge,
    /// The 200 response was not exactly the documented, well-formed response.
    Malformed(&'static str),
}

fn xml_char(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | ' '..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
}

/// Decodes S3 `encoding-type=url` text: `+` is a space and `%XX` is a byte.
fn decode_url(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' => {
                let hex = bytes.get(i + 1..i + 3)?;
                let hi = (hex[0] as char).to_digit(16)?;
                let lo = (hex[1] as char).to_digit(16)?;
                out.push((hi * 16 + lo) as u8);
                i += 2;
            }
            byte => out.push(byte),
        }
        i += 1;
    }
    String::from_utf8(out).ok()
}

fn leaf_text(reader: &mut Reader<&[u8]>, name: QName<'_>) -> Result<String, &'static str> {
    let raw = reader.read_text(name).map_err(|_| "unreadable element")?;
    let raw = raw.decode().map_err(|_| "undecodable text")?;
    if raw.contains('<') || raw.contains("]]>") {
        return Err("nested markup in scalar element");
    }
    let text = quick_xml::escape::unescape_with(&raw, quick_xml::escape::resolve_xml_entity)
        .map_err(|_| "invalid entity")?;
    if !text.chars().all(xml_char) {
        return Err("invalid XML character");
    }
    Ok(text.into_owned())
}

fn set_once(slot: &mut Option<String>, value: String) -> Result<(), &'static str> {
    if slot.replace(value).is_some() {
        return Err("duplicate element");
    }
    Ok(())
}

fn parse_bool(text: &str) -> Result<bool, &'static str> {
    match text {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err("invalid boolean"),
    }
}

fn parse_entry(
    reader: &mut Reader<&[u8]>,
    kind: KeyVersionKind,
    end: QName<'_>,
) -> Result<KeyVersionEntry, &'static str> {
    let (mut key, mut version_id, mut is_latest) = (None, None, None);
    loop {
        match reader.read_event().map_err(|_| "xml error")? {
            xml_events::Event::Start(tag) => {
                if tag.attributes().next().is_some() {
                    return Err("unexpected attributes");
                }
                match tag.name().as_ref() {
                    b"Key" => set_once(&mut key, leaf_text(reader, tag.name())?)?,
                    b"VersionId" => set_once(&mut version_id, leaf_text(reader, tag.name())?)?,
                    b"IsLatest" => set_once(&mut is_latest, leaf_text(reader, tag.name())?)?,
                    _ => {
                        reader
                            .read_to_end(tag.name())
                            .map_err(|_| "unreadable element")?;
                    }
                }
            }
            xml_events::Event::Text(text)
                if text
                    .iter()
                    .all(|byte| matches!(byte, b' ' | b'\r' | b'\n' | b'\t')) => {}
            xml_events::Event::End(tag) if tag.name() == end => break,
            _ => return Err("unexpected content in entry"),
        }
    }
    let key = decode_url(&key.ok_or("entry without key")?).ok_or("undecodable key")?;
    let is_latest = is_latest.as_deref().map(parse_bool).transpose()?;
    Ok(KeyVersionEntry {
        kind,
        key,
        version_id,
        is_latest,
    })
}

/// Parses and validates a ListObjectVersions body against the request that was sent.
pub(crate) fn parse_key_versions(
    body: &str,
    bucket: &str,
    key: &str,
) -> Result<KeyVersionsPage, &'static str> {
    if !body.chars().all(xml_char) {
        return Err("invalid XML character");
    }
    let mut reader = Reader::from_str(body);
    reader.config_mut().expand_empty_elements = true;
    reader.config_mut().check_comments = true;

    let mut root_seen = false;
    let mut root_closed = false;
    let (mut name, mut prefix, mut encoding, mut max_keys, mut truncated) =
        (None, None, None, None, None);
    let mut entries = Vec::new();
    let mut continuation_marker = false;

    loop {
        let position = reader.buffer_position();
        match reader.read_event().map_err(|_| "xml error")? {
            xml_events::Event::Decl(_) if position == 0 => {}
            xml_events::Event::Comment(_) => {}
            xml_events::Event::Text(text)
                if text
                    .iter()
                    .all(|byte| matches!(byte, b' ' | b'\r' | b'\n' | b'\t')) => {}
            xml_events::Event::Start(tag) if !root_seen => {
                if tag.name().as_ref() != b"ListVersionsResult" {
                    return Err("unexpected root element");
                }
                for attribute in tag.attributes() {
                    let attribute = attribute.map_err(|_| "invalid attribute")?;
                    if attribute.key.as_ref() != b"xmlns" {
                        return Err("unexpected root attribute");
                    }
                }
                root_seen = true;
            }
            xml_events::Event::Start(tag) if root_seen && !root_closed => {
                if tag.attributes().next().is_some() {
                    return Err("unexpected attributes");
                }
                let element = tag.name();
                match element.as_ref() {
                    b"Name" => set_once(&mut name, leaf_text(&mut reader, element)?)?,
                    b"Prefix" => set_once(&mut prefix, leaf_text(&mut reader, element)?)?,
                    b"EncodingType" => set_once(&mut encoding, leaf_text(&mut reader, element)?)?,
                    b"MaxKeys" => set_once(&mut max_keys, leaf_text(&mut reader, element)?)?,
                    b"IsTruncated" => set_once(&mut truncated, leaf_text(&mut reader, element)?)?,
                    b"KeyMarker" | b"VersionIdMarker" | b"Delimiter" => {
                        // None of these were requested. Empty echoes are fine.
                        if !leaf_text(&mut reader, element)?.is_empty() {
                            return Err("unrequested marker or delimiter");
                        }
                    }
                    b"Version" => {
                        entries.push(parse_entry(&mut reader, KeyVersionKind::Version, element)?);
                    }
                    b"DeleteMarker" => {
                        entries.push(parse_entry(
                            &mut reader,
                            KeyVersionKind::DeleteMarker,
                            element,
                        )?);
                    }
                    b"CommonPrefixes" => return Err("common prefixes without a delimiter"),
                    b"NextKeyMarker" | b"NextVersionIdMarker" => {
                        // Documented for truncated responses only. Never followed. An empty
                        // or absent marker is fine; a nonempty one is checked against
                        // `IsTruncated` below.
                        if !leaf_text(&mut reader, element)?.is_empty() {
                            continuation_marker = true;
                        }
                    }
                    _ => {
                        reader
                            .read_to_end(element)
                            .map_err(|_| "unreadable element")?;
                    }
                }
                if entries.len() > KEY_VERSIONS_MAX_KEYS {
                    return Err("more entries than max-keys");
                }
            }
            xml_events::Event::End(_) if root_seen && !root_closed => root_closed = true,
            xml_events::Event::Eof if root_closed => break,
            _ => return Err("unexpected content"),
        }
    }

    if name.as_deref() != Some(bucket) {
        return Err("response names another bucket");
    }
    if encoding.as_deref() != Some("url") {
        return Err("response is not url-encoded");
    }
    if max_keys.as_deref() != Some(KEY_VERSIONS_MAX_KEYS.to_string().as_str()) {
        return Err("response max-keys differs from request");
    }
    let echoed = decode_url(prefix.as_deref().ok_or("response without prefix")?)
        .ok_or("undecodable prefix")?;
    if echoed != key {
        return Err("response prefix differs from request");
    }
    let truncated = parse_bool(
        truncated
            .as_deref()
            .ok_or("response without truncation flag")?,
    )?;
    if continuation_marker && !truncated {
        return Err("continuation marker on a page that is not truncated");
    }

    let mut previous: Option<&str> = None;
    for entry in &entries {
        if !entry.key.starts_with(key) {
            return Err("entry outside requested prefix");
        }
        if previous.is_some_and(|previous| previous > entry.key.as_str()) {
            return Err("entries out of key order");
        }
        previous = Some(&entry.key);
    }
    Ok(KeyVersionsPage { entries, truncated })
}
