//! Which files belong to a table, and the rule that no two tables share any.
//!
//! Grants follow a table's ID while reads follow its location, so a principal
//! that could register a second table over the files of another one could read
//! them with a grant on its own table. Every registration therefore calls
//! [`require_separate_files`] on the state that it commits on: under the
//! catalog lock in the legacy writer, and inside the transaction of the
//! versioned authority.
//!
//! # New locations
//!
//! One file can have many spellings, and readers disagree about the unusual
//! ones. A new location therefore has to be in one plain form, which every
//! reader takes for the same folder ([`require_plain`]). Everything else is
//! refused instead of being normalized.
//!
//! # Stored locations
//!
//! A table from before that rule can have any location. It keeps working, and
//! it claims every place that some reader could take its location for
//! ([`readings`]), so that a new table cannot get at its files:
//!
//! - the schemes and HTTP addresses of one object store are the same (`s3`,
//!   `s3a` and `https://bucket.s3.amazonaws.com`), and letter case is ignored,
//!   because a local file store can ignore it;
//! - percent-encoding is decoded, and dot segments, queries and fragments count
//!   both as part of a name and as what a URL means by them.
//!
//! For new and stored locations alike:
//!
//! - Delta and Iceberg services drop the bucket and read the rest of the path
//!   inside the workspace, so for these formats the bucket does not separate
//!   two tables;
//! - a Delta table also uses `tables/{id}`, which is where a table without a
//!   location is.
//!
//! Nothing here runs when a table is read, renamed, described or dropped.
//! [`overlapping_tables`] and [`irregular_location`] find the tables that the
//! rule would refuse now, for an operator.
//!
//! # Cost
//!
//! A registration compares its places with those of every table in the
//! workspace, so it gets slower with their number. An index of claimed paths
//! would remove that; it belongs to the indexed catalog.

use std::borrow::Cow;
use std::collections::BTreeMap;

use arco_core::{ScopedStorage, TableFormat};
use icu_normalizer::ComposingNormalizerBorrowed;

use crate::error::{CatalogError, Result};
use crate::metastore::publish::is_location_bearing_property;
use crate::parquet_util::TableRecord;
use crate::writer::Table;

/// The answer to a registration over another table's files. It names neither
/// the table nor its owner.
const OVERLAP: &str = "table location overlaps the location of another table";

const NFC: ComposingNormalizerBorrowed<'static> = ComposingNormalizerBorrowed::new_nfc();

/// A bucket, container or host, qualified by its provider.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Store {
    name: String,
    /// The storage account of an Azure container. Empty if the URL has none.
    account: String,
}

impl Store {
    fn new(name: String) -> Self {
        Self {
            name,
            account: String::new(),
        }
    }

    fn may_be(&self, other: &Self) -> bool {
        self.name == other.name
            && (self.account == other.account
                || self.account.is_empty()
                || other.account.is_empty())
    }
}

/// A folder or file that a table uses, as folded path segments.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Place {
    /// Below the workspace's own storage prefix.
    Workspace(Vec<String>),
    /// Below the root of a store.
    Store(Store, Vec<String>),
}

impl Place {
    fn path(&self) -> &[String] {
        match self {
            Self::Workspace(path) | Self::Store(_, path) => path,
        }
    }

    /// Whether one of the two places is the other or contains it.
    fn overlaps(&self, other: &Self) -> bool {
        let same_root = match (self, other) {
            (Self::Workspace(_), Self::Workspace(_)) => true,
            (Self::Store(own, _), Self::Store(other, _)) => own.may_be(other),
            _ => false,
        };
        same_root
            && self
                .path()
                .iter()
                .zip(other.path())
                .all(|(own, other)| own == other)
    }
}

/// One way to take a location.
#[derive(Debug, PartialEq, Eq)]
struct Reading {
    /// The store and the path in it, if the location is a URL. The path has
    /// fewer segments than `segments` when the URL names the bucket there.
    store: Option<(Store, Vec<String>)>,
    segments: Vec<String>,
}

/// Every way that some reader could take a stored location. A location in the
/// plain form has one.
fn readings(raw: &str) -> Vec<Reading> {
    let raw = raw.trim();
    let mut readings = Vec::with_capacity(1);
    let whole = fold(raw);
    // A URL client stops at a query or fragment; an object key can have both.
    let cut = raw.find(['?', '#']).and_then(|end| raw.get(..end));
    // So does one that decodes first. A name that starts with an escaped `#`
    // does not count here: its table would claim the whole parent folder.
    let decoded_cut = whole
        .find(['?', '#'])
        .and_then(|end| whole.get(..end))
        .filter(|text| !text.ends_with('/'))
        .map(Cow::Borrowed);
    let texts = [Some(Cow::Borrowed(&*whole)), cut.map(fold), decoded_cut];
    for text in texts.into_iter().flatten() {
        let (scheme, rest) = split_scheme(&text);
        let (authority, path) = match scheme {
            Some(_) => rest.split_once('/').unwrap_or((rest, "")),
            None => ("", rest),
        };
        let named = path.split('/').filter(|segment| !segment.is_empty());
        let literal: Vec<String> = named.map(str::to_string).collect();
        let resolved = literal
            .iter()
            .any(|segment| segment == "." || segment == "..")
            .then(|| resolve_dots(&literal));
        for segments in std::iter::once(literal).chain(resolved) {
            let store = scheme.map(|scheme| store_of(scheme, authority, &segments));
            // A store at an address of its own usually has the bucket in the path.
            let own_address = store
                .as_ref()
                .is_some_and(|(store, _)| store.name.starts_with("http:"))
                .then(|| Reading {
                    store: Some(bucket_in_path("s3", "", &segments)),
                    segments: segments.clone(),
                });
            for reading in std::iter::once(Reading { store, segments }).chain(own_address) {
                if !readings.contains(&reading) {
                    readings.push(reading);
                }
            }
        }
    }
    readings
}

/// Removes the differences between spellings that some reader ignores: case,
/// Unicode composition, percent-encoding, control characters and backslashes.
fn fold(text: &str) -> Cow<'_, str> {
    let plain = text.bytes().all(|byte| {
        byte.is_ascii_graphic() && !matches!(byte, b'%' | b'\\') && !byte.is_ascii_uppercase()
    });
    if plain {
        return Cow::Borrowed(text);
    }
    let text: String = decode(text)
        .chars()
        .filter(|ch| !ch.is_control())
        .map(|ch| if ch == '\\' { '/' } else { ch })
        .collect();
    // Lower case can bring a composition apart.
    let lower = NFC.normalize(&text).to_lowercase();
    Cow::Owned(NFC.normalize(&lower).into_owned())
}

/// Decodes percent-encoding until nothing changes, and leaves an escape that
/// is not valid as it is. Each round shortens the text, so this ends.
fn decode(text: &str) -> String {
    let mut bytes = text.as_bytes().to_vec();
    while bytes.contains(&b'%') {
        let decoded = decode_once(&bytes);
        if decoded.len() == bytes.len() {
            break;
        }
        bytes = decoded;
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

fn decode_once(bytes: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut rest = bytes;
    while let Some((&byte, after)) = rest.split_first() {
        if let Some((value, after)) = escape(rest) {
            decoded.push(value);
            rest = after;
        } else {
            decoded.push(byte);
            rest = after;
        }
    }
    decoded
}

/// The byte of the escape that `bytes` starts with, and what follows it.
fn escape(bytes: &[u8]) -> Option<(u8, &[u8])> {
    let [b'%', high, low, rest @ ..] = bytes else {
        return None;
    };
    let digit = |byte: u8| {
        char::from(byte)
            .to_digit(16)
            .and_then(|digit| u8::try_from(digit).ok())
    };
    Some((digit(*high)? * 16 + digit(*low)?, rest))
}

/// Splits `scheme://rest`, and `scheme:/rest` as some libraries print it.
fn split_scheme(text: &str) -> (Option<&str>, &str) {
    if let Some((scheme, rest)) = text.split_once("://") {
        return (Some(scheme), rest);
    }
    match text.split_once(":/") {
        // `file:/a` has no authority, so the rest starts with the separator.
        Some(("file", _)) => (Some("file"), text.get("file:".len()..).unwrap_or_default()),
        Some((scheme, rest)) if !scheme.contains('/') => (Some(scheme), rest),
        _ => (None, text),
    }
}

fn resolve_dots(literal: &[String]) -> Vec<String> {
    let mut segments = Vec::with_capacity(literal.len());
    for segment in literal {
        match segment.as_str() {
            "." => {}
            ".." => {
                segments.pop();
            }
            _ => segments.push(segment.clone()),
        }
    }
    segments
}

/// The store of a URL and the path in it. All arguments are folded.
fn store_of(scheme: &str, authority: &str, path: &[String]) -> (Store, Vec<String>) {
    let (user, host) = authority.rsplit_once('@').unwrap_or(("", authority));
    let host = host.split(':').next().unwrap_or_default();
    let host = host.trim_end_matches('.');
    let whole = |name: String| (Store::new(name), path.to_vec());
    match scheme {
        "s3" | "s3a" | "s3n" => whole(format!("s3:{host}")),
        "gs" | "gcs" => whole(format!("gs:{host}")),
        "file" => whole("file:".to_string()),
        "abfs" | "abfss" | "wasb" | "wasbs" | "az" | "azure" => {
            let (container, account) = if user.is_empty() {
                (host, "")
            } else {
                let container = user.split(':').next().unwrap_or_default();
                (container, host.split('.').next().unwrap_or_default())
            };
            let store = Store {
                name: format!("az:{container}"),
                account: account.to_string(),
            };
            (store, path.to_vec())
        }
        "http" | "https" => {
            if let Some(host) = host
                .strip_suffix(".amazonaws.com")
                .or_else(|| host.strip_suffix(".amazonaws.com.cn"))
            {
                if host == "s3" || host.starts_with("s3.") || host.starts_with("s3-") {
                    return bucket_in_path("s3", "", path);
                }
                if let Some(end) = host.rfind(".s3").filter(|end| {
                    matches!(host.get(end + 3..), Some(rest) if rest.is_empty() || rest.starts_with(['.', '-']))
                }) {
                    return whole(format!("s3:{}", host.get(..end).unwrap_or_default()));
                }
            }
            if host.ends_with(".r2.cloudflarestorage.com") {
                return bucket_in_path("s3", "", path);
            }
            if host == "storage.googleapis.com" {
                return bucket_in_path("gs", "", path);
            }
            if let Some(bucket) = host.strip_suffix(".storage.googleapis.com") {
                return whole(format!("gs:{bucket}"));
            }
            if let Some(account) = host
                .strip_suffix(".blob.core.windows.net")
                .or_else(|| host.strip_suffix(".dfs.core.windows.net"))
            {
                return bucket_in_path("az", account, path);
            }
            whole(format!("http:{host}"))
        }
        _ => whole(format!("{scheme}:{host}")),
    }
}

/// The store of an address whose first path segment names the bucket.
fn bucket_in_path(provider: &str, account: &str, path: &[String]) -> (Store, Vec<String>) {
    let (bucket, key) = path
        .split_first()
        .map_or(("", Vec::new()), |(bucket, key)| {
            (bucket.as_str(), key.to_vec())
        });
    let store = Store {
        name: format!("{provider}:{bucket}"),
        account: account.to_string(),
    };
    (store, key)
}

fn refused(message: &str) -> CatalogError {
    CatalogError::Validation {
        message: format!("a table location {message}"),
    }
}

/// Refuses a location that is not in the plain form: `scheme://bucket/folder`
/// or a path in the workspace, without anything that readers disagree about.
fn require_plain(raw: &str) -> Result<()> {
    let (scheme, rest) = match raw.split_once("://") {
        Some((scheme, rest)) => (Some(scheme), rest),
        None => (None, raw),
    };
    let path = match scheme {
        None => {
            if rest
                .split('/')
                .next()
                .is_some_and(|name| name.contains(':'))
            {
                return Err(refused(
                    "must be a path in the workspace or scheme://bucket/folder",
                ));
            }
            rest
        }
        // A file URL has no host.
        Some("file") => rest
            .strip_prefix('/')
            .ok_or_else(|| refused("on a file system must be file:///folder"))?,
        // `memory` is the in-process store of Iceberg clients, for tests.
        Some("s3" | "s3a" | "s3n" | "gs" | "gcs" | "hdfs" | "memory") => {
            let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
            require_name(bucket)?;
            path
        }
        Some("abfs" | "abfss" | "wasb" | "wasbs") => {
            let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
            let (container, host) = authority
                .split_once('@')
                .ok_or_else(|| refused("on Azure must name container@account"))?;
            require_name(container)?;
            require_name(host)?;
            path
        }
        Some(_) => {
            return Err(refused(
                "must use a supported lower-case scheme: s3, s3a, s3n, gs, gcs, abfs, abfss, \
                 wasb, wasbs, hdfs or file",
            ));
        }
    };
    require_plain_path(path)
}

/// Refuses a bucket or host with a user, a port, an escape or an outer dot.
fn require_name(name: &str) -> Result<()> {
    let plain = !name.is_empty()
        && !name.starts_with('.')
        && !name.ends_with('.')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'));
    if plain {
        Ok(())
    } else {
        Err(refused(
            "must name its bucket without a user, a port or escapes",
        ))
    }
}

fn require_plain_path(path: &str) -> Result<()> {
    if path.contains(['\\', '?', '#']) {
        return Err(refused("must not contain '\\', '?' or '#'"));
    }
    let path = path.strip_suffix('/').unwrap_or(path);
    for segment in path.split('/') {
        match segment {
            "" => {
                return Err(refused(
                    "must be a folder inside the storage, without empty segments",
                ));
            }
            "." | ".." => return Err(refused("must not contain '.' or '..' segments")),
            _ => {}
        }
    }
    let mut decoded = Vec::with_capacity(path.len());
    let mut rest = path.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        if byte != b'%' {
            decoded.push(byte);
            rest = after;
            continue;
        }
        let (value, after) = escape(rest).ok_or_else(|| refused("has an invalid escape"))?;
        if matches!(value, b'?' | b'#') {
            return Err(refused("must not contain '?' or '#', escaped or not"));
        }
        if may_be_literal(value) || (value == b'%' && escape_follows(after)) {
            return Err(refused("must not escape a character that needs no escape"));
        }
        decoded.push(value);
        rest = after;
    }
    let decoded = String::from_utf8(decoded).map_err(|_| refused("must decode to UTF-8 text"))?;
    if decoded.split('/').any(|name| name.trim() != name) {
        return Err(refused("must not have spaces around a name"));
    }
    if decoded.contains(char::is_control) {
        return Err(refused("must not contain control characters"));
    }
    if !NFC.is_normalized(&decoded) {
        return Err(refused("must be in Unicode normalization form C"));
    }
    Ok(())
}

/// Whether a path can have `byte` as it is, or must not have it at all. Such a
/// byte has no reason to be escaped.
const fn may_be_literal(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
                | b'/'
                | b'\\'
        )
}

/// Whether a decoded `%` in front of `rest` would be an escape again.
fn escape_follows(rest: &[u8]) -> bool {
    matches!(rest, [high, low, ..] if high.is_ascii_hexdigit() && low.is_ascii_hexdigit())
}

/// The storage prefix of one workspace.
///
/// An authority that is not rooted at one workspace has no workspace segment.
struct Scope {
    exact: Vec<String>,
    folded: Vec<String>,
}

impl Scope {
    fn new(tenant: &str, workspace: Option<&str>) -> Self {
        let tenant = format!("tenant={tenant}");
        let workspace = workspace.map(|id| format!("workspace={id}"));
        let exact: Vec<String> = std::iter::once(tenant).chain(workspace).collect();
        let folded = exact.iter().map(|part| fold(part).into_owned()).collect();
        Self { exact, folded }
    }

    fn of(storage: &ScopedStorage) -> Self {
        Self::new(storage.tenant_id(), Some(storage.workspace_id()))
    }

    /// Every place that some reader could take `location` for.
    fn places(&self, location: &str, bucket_ignored: bool) -> Vec<Place> {
        let mut places = Vec::with_capacity(3);
        for Reading { store, segments } in readings(location) {
            let in_workspace = store.is_none() || bucket_ignored;
            // The path without the bucket, if the URL names the bucket there.
            let key = store
                .as_ref()
                .map(|(_, key)| key)
                .filter(|key| **key != segments);
            for path in std::iter::once(&segments).chain(key) {
                // The services remove the workspace's prefix at the start only.
                if let Some(below) = path.strip_prefix(self.folded.as_slice()) {
                    places.push(Place::Workspace(below.to_vec()));
                } else if self.folded.starts_with(path) {
                    // Above the workspace: it contains every table.
                    places.push(Place::Workspace(Vec::new()));
                }
            }
            if let Some(key) = key.filter(|_| in_workspace) {
                places.push(Place::Workspace(key.clone()));
            }
            match store {
                Some((store, path)) => places.push(Place::Store(store, path)),
                // An engine reads a path without a scheme from its file system.
                None => places.push(Place::Store(
                    Store::new("file:".to_string()),
                    segments.clone(),
                )),
            }
            if in_workspace {
                places.push(Place::Workspace(segments));
            }
        }
        places
    }

    /// Refuses a location that no table should be registered at, whatever
    /// other tables there are.
    fn require_table_folder(&self, location: &str) -> Result<()> {
        require_plain(location)?;
        let path = match location.split_once("://") {
            Some(("file", rest)) => rest.trim_start_matches('/'),
            Some((_, rest)) => rest.split_once('/').map_or("", |(_, path)| path),
            None => location,
        };
        let segments: Vec<&str> = path.trim_end_matches('/').split('/').collect();
        let scoped = segments
            .first()
            .is_some_and(|first| fold(first).starts_with("tenant="));
        let inside = segments.len() > self.exact.len()
            && segments
                .iter()
                .zip(&self.exact)
                .all(|(own, part)| own == part);
        if scoped && !inside {
            return Err(refused("must be a folder inside this workspace's storage"));
        }
        Ok(())
    }
}

/// The properties of a table as its authority stores them.
enum Properties<'a> {
    Map(Option<&'a BTreeMap<String, String>>),
    Json(Option<&'a str>),
}

/// The part of a stored table that says which files it uses.
pub(crate) struct Claim<'a> {
    id: &'a str,
    location: Option<&'a str>,
    format: Option<&'a str>,
    properties: Properties<'a>,
}

impl<'a> From<&'a Table> for Claim<'a> {
    fn from(table: &'a Table) -> Self {
        Self {
            id: &table.id,
            location: table.location.as_deref(),
            format: table.format.as_deref(),
            properties: Properties::Map(table.properties.as_ref()),
        }
    }
}

impl<'a> From<&'a TableRecord> for Claim<'a> {
    fn from(table: &'a TableRecord) -> Self {
        Self {
            id: &table.id,
            location: table.location.as_deref(),
            format: table.format.as_deref(),
            properties: Properties::Json(table.properties_json.as_deref()),
        }
    }
}

impl Claim<'_> {
    /// Every place where the table has files.
    fn places(&self, scope: &Scope) -> Result<Vec<Place>> {
        // An unknown stored format is compared in the strict way.
        let format = TableFormat::effective(self.format).unwrap_or(TableFormat::Delta);
        let bucket_ignored = format != TableFormat::Parquet;
        let mut places = Vec::with_capacity(4);
        if let Some(location) = self.location {
            places.extend(scope.places(location, bucket_ignored));
        }
        let mut declare = |properties: &BTreeMap<String, String>| {
            for path in declared_paths(Some(properties)) {
                places.extend(scope.places(path, bucket_ignored));
            }
        };
        match self.properties {
            Properties::Map(Some(properties)) => declare(properties),
            // Most tables declare no path, so look before decoding.
            Properties::Json(Some(json)) if json.contains(".path") || json.contains("\\u") => {
                declare(&serde_json::from_str(json).map_err(|error| {
                    CatalogError::Serialization {
                        message: format!("failed to parse UC properties JSON: {error}"),
                    }
                })?);
            }
            Properties::Map(None) | Properties::Json(_) => {}
        }
        if self.location.is_none() || format == TableFormat::Delta {
            places.push(Place::Workspace(vec![
                "tables".into(),
                self.id.to_lowercase(),
            ]));
        }
        Ok(places)
    }
}

fn overlap_any(own: &[Place], other: &[Place]) -> bool {
    own.iter()
        .any(|own| other.iter().any(|other| own.overlaps(other)))
}

/// The paths other than its location that a table's properties send files to.
fn declared_paths(properties: Option<&BTreeMap<String, String>>) -> impl Iterator<Item = &str> {
    properties
        .into_iter()
        .flatten()
        .filter(|(key, _)| is_location_bearing_property(key))
        .map(|(_, path)| path.as_str())
}

/// Every path of `table` that the caller chose.
fn named_paths(table: &Table) -> impl Iterator<Item = &str> {
    table
        .location
        .as_deref()
        .into_iter()
        .chain(declared_paths(table.properties.as_ref()))
}

/// Refuses `table` when one of its paths is not in the plain form, or when it
/// would share files with one of `existing`, which must be the tables of the
/// state that the registration commits on. A row with the ID of `table` does
/// not count.
pub(crate) fn require_separate_files<'a, C: Into<Claim<'a>>>(
    tenant: &str,
    workspace: Option<&str>,
    table: &Table,
    existing: impl IntoIterator<Item = C>,
) -> Result<()> {
    let scope = Scope::new(tenant, workspace);
    for path in named_paths(table) {
        scope.require_table_folder(path)?;
    }
    require_unshared(&scope, table, existing)
}

/// [`require_separate_files`] for a change of a stored table that leaves its
/// location as it is. The location may be older than the plain form.
pub(crate) fn require_unshared_files<'a, C: Into<Claim<'a>>>(
    tenant: &str,
    workspace: Option<&str>,
    table: &Table,
    existing: impl IntoIterator<Item = C>,
) -> Result<()> {
    require_unshared(&Scope::new(tenant, workspace), table, existing)
}

fn require_unshared<'a, C: Into<Claim<'a>>>(
    scope: &Scope,
    table: &Table,
    existing: impl IntoIterator<Item = C>,
) -> Result<()> {
    let own = Claim::from(table).places(scope)?;
    for other in existing {
        let other = other.into();
        if other.id != table.id && overlap_any(&own, &other.places(scope)?) {
            return Err(overlap());
        }
    }
    Ok(())
}

fn overlap() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 409,
        message: OVERLAP.to_string(),
    }
}

/// The files of the tables of a workspace, to compare several paths with.
pub struct ClaimedFiles {
    scope: Scope,
    places: Vec<Place>,
}

impl ClaimedFiles {
    /// The files of `tables`, except those of the table with the ID `except`.
    ///
    /// # Errors
    ///
    /// Returns an error if a table cannot be decoded.
    pub fn new(storage: &ScopedStorage, tables: &[Table], except: Option<&str>) -> Result<Self> {
        let scope = Scope::of(storage);
        let mut places = Vec::with_capacity(tables.len());
        for table in tables {
            if Some(table.id.as_str()) != except {
                places.extend(Claim::from(table).places(&scope)?);
            }
        }
        Ok(Self { scope, places })
    }

    /// Refuses a path that a caller names when it is one of these files.
    ///
    /// # Errors
    ///
    /// Returns the same conflict as a registration over another table's files,
    /// or a validation error for a path that no table could have.
    pub fn require_unclaimed(&self, path: &str) -> Result<()> {
        self.scope.require_table_folder(path)?;
        if overlap_any(&self.scope.places(path, true), &self.places) {
            return Err(overlap());
        }
        Ok(())
    }
}

/// Whether every reader takes `path` for `location` or a path below it.
///
/// The path has to continue the text of the location with plain names. Another
/// spelling of the same folder is not enough: some reader would take it for a
/// different one.
#[must_use]
pub fn is_inside_location(storage: &ScopedStorage, location: &str, path: &str) -> bool {
    let scope = Scope::of(storage);
    // The root of a store or of the workspace is not a table's own folder.
    let is_root = scope
        .places(location, true)
        .iter()
        .any(|place| place.path().is_empty());
    let Some(below) = path.strip_prefix(location.trim_end_matches('/')) else {
        return false;
    };
    // An older location may be in no plain form itself.
    let plain = require_plain(location).is_err() || scope.require_table_folder(path).is_ok();
    !is_root
        && plain
        && (below.is_empty()
            || below
                .strip_prefix('/')
                .is_some_and(|below| below.is_empty() || require_plain_path(below).is_ok()))
}

/// Pairs of tables that share files, for tables registered before the catalog
/// refused that.
///
/// # Errors
///
/// Returns an error if a table cannot be decoded.
pub fn overlapping_tables<'a>(
    tenant: &str,
    workspace: &str,
    tables: &'a [Table],
) -> Result<Vec<(&'a Table, &'a Table)>> {
    let scope = Scope::new(tenant, Some(workspace));
    let files = tables
        .iter()
        .map(|table| Ok((table, Claim::from(table).places(&scope)?)))
        .collect::<Result<Vec<_>>>()?;
    let mut pairs = Vec::new();
    for (index, (one, own)) in files.iter().enumerate() {
        for (other, places) in files.iter().skip(index + 1) {
            if overlap_any(own, places) {
                pairs.push((*one, *other));
            }
        }
    }
    Ok(pairs)
}

/// Why the catalog would refuse the location or a declared path of `table` if
/// it were registered now, whatever other tables there are.
#[must_use]
pub fn irregular_location(tenant: &str, workspace: &str, table: &Table) -> Option<String> {
    let scope = Scope::new(tenant, Some(workspace));
    named_paths(table)
        .find_map(|path| scope.require_table_folder(path).err())
        .map(|error| match error {
            CatalogError::Validation { message } => message,
            error => error.to_string(),
        })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn table(id: &str, location: Option<&str>, format: &str) -> Table {
        Table {
            id: id.to_string(),
            namespace_id: "ns".to_string(),
            name: format!("name-{id}"),
            description: None,
            location: location.map(str::to_string),
            format: Some(format.to_string()),
            table_type: None,
            properties: None,
            created_at: 0,
            updated_at: 0,
            owner_principal_id: None,
        }
    }

    fn with_data_path(mut table: Table, path: &str) -> Table {
        let properties = [("write.data.path".to_string(), path.to_string())];
        table.properties = Some(properties.into_iter().collect());
        table
    }

    fn register(new: &Table, existing: &[Table]) -> Result<()> {
        require_separate_files("acme", Some("prod"), new, existing)
    }

    fn status(result: Result<()>) -> Option<u16> {
        result.err().and_then(|error| error.http_status_code())
    }

    #[test]
    fn one_folder_has_many_spellings() {
        let new = table("b", Some("s3://lake/raw/Orders"), "parquet");
        for same in [
            "s3://lake/raw/Orders",
            "S3A://LAKE/raw/orders/",
            "s3://lake/raw//orders",
            "s3://lake/raw/%4Frders",
            "s3://lake/raw/%254Frders",
            "s3://lake/raw%2Forders",
            "s3://lake/raw/orders?version=1",
            "s3://lake/raw",
            "s3://lake/raw/orders/part/0.parquet",
            "https://lake.s3.us-east-2.amazonaws.com/raw/orders",
            "https://lake.s3.dualstack.us-east-2.amazonaws.com/raw/orders",
            "https://%6Cake.s3.amazonaws.com:443/raw/orders",
            "https://s3.us-east-2.amazonaws.com/lake/raw/orders/part",
        ] {
            let result = register(&new, &[table("a", Some(same), "parquet")]);
            assert_eq!(status(result), Some(409), "{same}");
        }
        for apart in [
            "s3://lake/raw/orders2",
            "s3://lake/raw/order",
            "s3://lake/raw/orders.old/part",
            "s3://other/raw/orders",
            "gs://lake/raw/orders",
            "https://lake.example.com/raw/orders",
            "https://s3.us-east-2.amazonaws.com/other/raw/orders",
            "raw/orders",
        ] {
            register(&new, &[table("a", Some(apart), "parquet")]).expect(apart);
        }
    }

    #[test]
    fn a_location_is_a_folder_of_this_workspace() {
        for outside in [
            "s3://lake",
            "/",
            "s3://lake/a/../b",
            "s3://lake/a/%2e%2e/b",
            "./a",
            "a\u{0}b",
            "s3://lake/tenant=acme",
            "s3://lake/tenant=acme/workspace=prod/",
            "s3://lake/tenant=acme/workspace=other/orders",
            "s3://lake/tenant=rival/workspace=prod/orders",
        ] {
            let result = register(&table("b", Some(outside), "delta"), &[]);
            assert_eq!(status(result), Some(400), "{outside}");
            let result = register(
                &with_data_path(table("b", Some("orders"), "iceberg"), outside),
                &[],
            );
            assert_eq!(status(result), Some(400), "{outside} as a property");
        }
    }

    #[test]
    fn other_stores_have_url_spellings_too() {
        for (uri, url) in [
            ("gs://lake/raw", "https://storage.googleapis.com/lake/raw"),
            ("gs://lake/raw", "https://lake.storage.googleapis.com/raw"),
            (
                "abfss://files@account.dfs.core.windows.net/raw",
                "https://account.blob.core.windows.net/files/raw",
            ),
            (
                "abfss://files@account.dfs.core.windows.net/raw",
                "wasbs://files@account.blob.core.windows.net/raw",
            ),
        ] {
            let result = register(
                &table("b", Some(uri), "parquet"),
                &[table("a", Some(url), "parquet")],
            );
            assert_eq!(status(result), Some(409), "{uri} {url}");
        }
    }

    /// Delta and Iceberg services read any bucket as the workspace's own.
    #[test]
    fn the_bucket_separates_parquet_tables_only() {
        let own = "s3://lake/tenant=acme/workspace=prod/raw/orders";
        for (format, expected) in [
            ("parquet", None),
            ("delta", Some(409)),
            ("iceberg", Some(409)),
        ] {
            let result = register(
                &table("b", Some("s3://elsewhere/raw/orders"), format),
                &[table("a", Some(own), "parquet")],
            );
            assert_eq!(status(result), expected, "{format}");
        }
        let scoped_elsewhere = "s3://elsewhere/tenant=acme/workspace=prod/raw/orders";
        let result = register(
            &table("b", Some(scoped_elsewhere), "parquet"),
            &[table("a", Some("raw/orders"), "delta")],
        );
        assert_eq!(status(result), Some(409));
    }

    #[test]
    fn default_locations_and_declared_paths_count() {
        let result = register(
            &table("b", Some("tables/A"), "delta"),
            &[table("a", None, "delta")],
        );
        assert_eq!(status(result), Some(409));
        let result = register(
            &table("b", Some("raw/files/part"), "iceberg"),
            &[with_data_path(
                table("a", Some("raw/a"), "iceberg"),
                "raw/files",
            )],
        );
        assert_eq!(status(result), Some(409));
        let result = register(
            &with_data_path(table("b", Some("raw/b"), "iceberg"), "raw/a/files"),
            &[table("a", Some("raw/a"), "iceberg")],
        );
        assert_eq!(status(result), Some(409));
        // Inside its own location a table may put files where it likes.
        register(
            &with_data_path(table("b", Some("raw/b"), "iceberg"), "raw/b/files"),
            &[table("a", Some("raw/a"), "iceberg")],
        )
        .expect("own folder");
    }

    #[test]
    fn overlapping_tables_are_reported_in_pairs() {
        let tables = [
            table("a", Some("raw/a"), "delta"),
            table("b", Some("raw/b"), "delta"),
            table("c", Some("raw/a/part"), "delta"),
        ];
        let pairs = overlapping_tables("acme", "prod", &tables).expect("pairs");
        let ids: Vec<_> = pairs
            .iter()
            .map(|(one, other)| (one.id.as_str(), other.id.as_str()))
            .collect();
        assert_eq!(ids, [("a", "c")]);
    }

    fn storage() -> ScopedStorage {
        let backend = std::sync::Arc::new(arco_core::storage::MemoryBackend::new());
        ScopedStorage::new(backend, "acme", "prod").expect("storage")
    }

    /// A commit cannot name a folder that only some reader takes for a folder
    /// of the table.
    #[test]
    fn a_path_is_inside_a_location_for_every_reader() {
        let scoped = "tenant=acme/workspace=prod";
        let own_bucket = "s3://lake/raw/a".to_string();
        let scoped_bucket = format!("s3://lake/{scoped}/raw/a");
        let default = format!("{scoped}/warehouse/sales/a");
        let mut wrong = Vec::new();
        for (location, path) in [
            (
                own_bucket.as_str(),
                "s3://lake/victim/tenant=acme/workspace=prod/raw/a",
            ),
            ("warehouse/sales/a", "s3://corp/warehouse/sales/a"),
            (default.as_str(), "s3://corp/warehouse/sales/a"),
            (scoped_bucket.as_str(), "s3://lake/raw/a"),
            (own_bucket.as_str(), "s3://other/raw/a/files"),
            (own_bucket.as_str(), "gs://lake/raw/a/files"),
            (own_bucket.as_str(), "s3://lake/RAW/a/files"),
            (own_bucket.as_str(), "raw/a/files"),
            (own_bucket.as_str(), "s3://lake/raw/a2"),
            (own_bucket.as_str(), "s3://lake/raw/a/../b"),
            (own_bucket.as_str(), "s3://lake/raw/a/%2e%2e/b"),
            (own_bucket.as_str(), "s3://lake/raw/a/%ff/%2e%2e/%2e%2e/b"),
            (own_bucket.as_str(), "s3://lake/raw/a/x?y"),
            (
                "abfss://files@account.dfs.core.windows.net/raw/a",
                "abfss://files@account.example.com/raw/a/files",
            ),
            ("s3://lake", "s3://lake/victim"),
            (
                "s3://lake/tenant=acme/workspace=prod",
                "s3://lake/tenant=acme/workspace=prod/b",
            ),
        ] {
            if is_inside_location(&storage(), location, path) {
                wrong.push(format!("{location} {path}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        for location in [
            own_bucket.as_str(),
            scoped_bucket.as_str(),
            default.as_str(),
            "warehouse/sales/a",
            "abfss://files@account.dfs.core.windows.net/raw/a",
        ] {
            for path in [
                location.to_string(),
                format!("{location}/files"),
                format!("{location}/files/"),
            ] {
                assert!(
                    is_inside_location(&storage(), location, &path),
                    "{location} {path}"
                );
            }
        }
    }

    #[test]
    fn every_path_property_counts() {
        let existing = [table("a", Some("raw/a"), "iceberg")];
        for key in [
            "write.data.path",
            "write.metadata.path",
            "write.object-storage.path",
            "write.folder-storage.path",
            "write.files.path",
        ] {
            let mut new = table("b", Some("raw/b"), "iceberg");
            let properties = [(key.to_string(), "raw/a/files".to_string())];
            new.properties = Some(properties.into_iter().collect());
            assert_eq!(status(register(&new, &existing)), Some(409), "{key}");
        }
        // A column may have the name `path`.
        let mut new = table("b", Some("raw/b"), "iceberg");
        let properties = [(
            "write.parquet.bloom-filter-enabled.column.path".to_string(),
            "raw/a".to_string(),
        )];
        new.properties = Some(properties.into_iter().collect());
        register(&new, &existing).expect("not a location");
    }

    /// A new table gets one plain spelling.
    #[test]
    fn unusual_spellings_are_refused() {
        let mut wrong = Vec::new();
        for unusual in [
            "s3://lake/raw/%ff/%2e%2e/victim",
            "s3://lake/raw/%ff/%56ictim",
            "s3://lake/raw/%56ictim",
            "s3://lake/raw/day%3D1",
            "s3://lake/raw%2Fvictim",
            "s3://lake/raw%5Cvictim",
            "s3://lake/raw/%2541",
            "s3://lake/raw/100%",
            "s3://lake/raw/%zz",
            "s3://lake/raw/%00victim",
            "s3://lake/raw/vic%0atim",
            "s3://lake/raw/vic\ttim",
            "s3://lake%2Fvictim/raw",
            "s3://key@lake/raw",
            "s3://lake:443/raw",
            "gs://lake:443/raw",
            "gs://user:secret@lake/raw",
            "s3://lake./raw",
            "s3:///raw",
            "https://s3.us-east-1.amazonaws.com/lake",
            "https://s3.us-east-1.amazonaws.com/lake/raw",
            "https://lake.s3.amazonaws.com/raw",
            "s3://lake/raw?version=1",
            "s3://lake/raw#part",
            "raw/victim?version=1",
            "raw/victim#part",
            "s3://lake/raw//victim",
            "s3://lake//raw",
            "/raw/victim",
            "raw\\victim",
            "s3://lake/raw/cafe\u{301}",
            "s3://lake/raw/cafe%CC%81",
            "s3:/lake/raw",
            "file:/raw/victim",
            "file://host/raw/victim",
            "S3://lake/raw",
            "unknown://lake/raw",
            "abfss://files/raw",
            " s3://lake/raw",
            "",
        ] {
            let result = register(&table("b", Some(unusual), "parquet"), &[]);
            if status(result) != Some(400) {
                wrong.push(unusual);
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        for plain in [
            "s3://lake/raw/orders",
            "s3://lake/raw/orders/",
            "s3a://lake/raw/day=1",
            "s3://lake/raw/a%20b",
            "s3://lake/raw/a b",
            "s3://lake/raw/100%25-complete",
            "s3://lake/raw/%C3%BCber",
            "s3://lake/raw/\u{fc}ber",
            "gs://my_bucket.example/raw",
            "abfss://files@account.dfs.core.windows.net/raw",
            "file:///raw/orders",
            "memory://localhost/raw/orders",
            "raw/orders",
            "tenant=acme/workspace=prod/raw/orders",
        ] {
            register(&table("b", Some(plain), "parquet"), &[]).expect(plain);
        }
    }

    /// Tables from before the plain form are still compared with new ones.
    #[test]
    fn stored_unusual_spellings_still_claim_their_files() {
        let mut wrong = Vec::new();
        for (stored, new) in [
            ("s3://lake/raw/%ff/%2e%2e/victim", "s3://lake/raw/victim"),
            ("s3://lake/%ff/%56ictim", "s3://lake/\u{fffd}/victim"),
            ("s3://lake/raw/%56ictim", "s3://lake/raw/victim"),
            ("s3://lake/raw/vic%0atim", "s3://lake/raw/victim"),
            ("s3://lake/raw/a/../victim", "s3://lake/raw/victim"),
            ("s3://lake/raw/a/../victim", "s3://lake/raw/a"),
            ("s3://lake%2Fvictim/raw", "s3://lake/victim"),
            ("s3://key:secret@lake:443/raw", "s3://lake/raw"),
            ("gs://lake:443/raw", "gs://lake/raw"),
            ("https://lake.s3.amazonaws.com./raw", "s3://lake/raw"),
            (
                "https://s3.us-east-1.amazonaws.com/lake",
                "s3://lake/raw/victim",
            ),
            ("s3://lake/raw?version=1", "s3://lake/raw"),
            ("raw/victim#part", "raw/victim"),
            ("s3://lake/raw/cafe\u{301}", "s3://lake/raw/caf\u{e9}"),
            ("s3://lake/raw/CAFE%CC%81", "s3://lake/raw/caf%C3%A9"),
            ("/raw/victim", "raw/victim"),
            ("file:/raw/victim", "file:///raw/victim"),
            ("file:///raw/victim", "raw/victim"),
            (
                "az://files/raw",
                "abfss://files@account.dfs.core.windows.net/raw",
            ),
        ] {
            let result = register(
                &table("b", Some(new), "parquet"),
                &[table("a", Some(stored), "parquet")],
            );
            if status(result) != Some(409) {
                wrong.push((stored, new));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// URLs that name their bucket in the path.
    const PATH_STYLE: [&str; 6] = [
        "https://s3.us-east-1.amazonaws.com/lake",
        "https://storage.googleapis.com/lake",
        "https://account.blob.core.windows.net/lake",
        "https://account.dfs.core.windows.net/lake",
        "https://account.r2.cloudflarestorage.com/lake",
        "http://127.0.0.1:9000/lake",
    ];

    /// A change of format compares two stored tables, which can both have such
    /// a URL. A new location cannot.
    fn change(table: &Table, existing: &[Table]) -> Result<()> {
        require_unshared_files("acme", Some("prod"), table, existing)
    }

    #[test]
    fn a_bucket_in_the_path_does_not_hide_the_workspace() {
        let mut wrong = Vec::new();
        for root in PATH_STYLE {
            let scoped = format!("{root}/tenant=acme/workspace=prod/raw/orders");
            let plain = format!("{root}/raw/orders");
            for (stored, stored_format) in [
                (&scoped, "parquet"),
                (&scoped, "delta"),
                (&scoped, "iceberg"),
                (&plain, "delta"),
                (&plain, "iceberg"),
            ] {
                let stored = table("a", Some(stored), stored_format);
                for format in ["delta", "iceberg"] {
                    for new in [
                        "raw/orders",
                        "raw/orders/part",
                        "raw",
                        "s3://other/raw/orders",
                        "s3://other/tenant=acme/workspace=prod/raw/orders",
                    ] {
                        let new = table("b", Some(new), format);
                        for result in [
                            register(&new, std::slice::from_ref(&stored)),
                            change(&stored, std::slice::from_ref(&new)),
                        ] {
                            if status(result) != Some(409) {
                                wrong.push(format!("{stored:?} {new:?}"));
                            }
                        }
                    }
                    for apart in ["raw/orders2", "raw/other", "s3://other/raw/other"] {
                        let new = table("b", Some(apart), format);
                        register(&new, std::slice::from_ref(&stored)).expect(apart);
                        change(&stored, std::slice::from_ref(&new)).expect(apart);
                    }
                }
            }
            // Its own bucket is all that another Parquet table uses.
            let parquet = table("a", Some(&plain), "parquet");
            register(&table("b", Some("raw/orders"), "delta"), &[parquet]).expect(root);
            let new = table("b", Some(&plain), "parquet");
            assert_eq!(status(register(&new, &[])), Some(400), "{root}");
        }
        assert!(wrong.is_empty(), "{} {wrong:#?}", wrong.len());
    }

    /// A location above the workspace has every table of it inside.
    #[test]
    fn a_bucket_in_the_path_can_be_above_the_workspace() {
        let mut wrong = Vec::new();
        for root in PATH_STYLE {
            for above in ["", "/tenant=acme", "/tenant=acme/workspace=prod"] {
                let above = format!("{root}{above}");
                let result = register(
                    &table("b", Some("raw/orders"), "delta"),
                    &[table("a", Some(&above), "parquet")],
                );
                if status(result) != Some(409) {
                    wrong.push(above);
                }
            }
            let beside = format!("{root}/tenant=acme/workspace=other");
            let stored = table("a", Some(&beside), "parquet");
            register(&table("b", Some("raw/orders"), "delta"), &[stored]).expect(&beside);
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn an_escaped_query_or_fragment_counts_both_ways() {
        for stored in ["s3://lake/raw/orders%3Fv=1", "s3://lake/raw/orders%23part"] {
            let stored = [table("a", Some(stored), "parquet")];
            let result = register(
                &table("b", Some("s3://lake/raw/orders"), "parquet"),
                &stored,
            );
            assert_eq!(status(result), Some(409), "{stored:?}");
        }
        // A name that starts with the character does not claim its parent.
        let stored = [table("a", Some("s3://lake/raw/%23old"), "parquet")];
        register(
            &table("b", Some("s3://lake/raw/orders"), "parquet"),
            &stored,
        )
        .expect("apart");
        for new in ["s3://lake/raw/orders%3Fv=1", "s3://lake/raw/%23old"] {
            let result = register(&table("b", Some(new), "parquet"), &[]);
            assert_eq!(status(result), Some(400), "{new}");
        }
    }

    #[test]
    fn an_escaped_space_is_still_a_space_around_a_name() {
        for outer in [
            "s3://lake/raw/%20orders",
            "s3://lake/raw/orders%20",
            "s3://lake/%20/orders",
            "raw%20/orders",
            "s3://lake/raw/orders%C2%A0",
        ] {
            let result = register(&table("b", Some(outer), "parquet"), &[]);
            assert_eq!(status(result), Some(400), "{outer}");
        }
        register(&table("b", Some("s3://lake/a%20b/c%20d"), "parquet"), &[]).expect("inside");
    }
}
