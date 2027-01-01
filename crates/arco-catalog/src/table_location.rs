//! Which files belong to a table, and the rule that no two tables share any.
//!
//! Grants follow a table's ID while reads follow its location, so a principal
//! that could register a second table over the files of another one could read
//! them with a grant on its own table. Every registration therefore calls
//! [`require_separate_files`] on the state that it commits on: under the
//! catalog lock in the legacy writer, and inside the transaction of the
//! versioned authority.
//!
//! The comparison is deliberately broad. One file can be addressed by several
//! spellings, and the services that open it do not all read a location in the
//! same way, so two locations count as the same when any of them would reach
//! the same files:
//!
//! - the schemes and HTTP addresses of one object store are the same (`s3`,
//!   `s3a` and `https://bucket.s3.amazonaws.com`), and letter case is ignored,
//!   because a local file store can ignore it;
//! - percent-encoding is decoded until nothing changes, and empty and dot
//!   segments are removed;
//! - Delta and Iceberg services drop the bucket and read the rest of the path
//!   inside the workspace, so for these formats the bucket does not separate
//!   two tables;
//! - a Delta table also uses `tables/{id}`, which is where a table without a
//!   location is.
//!
//! Tables that already share files stay as they are: nothing here runs when a
//! table is read, renamed, described or dropped. [`overlapping_tables`] lists
//! them for an operator.

use std::collections::BTreeMap;

use arco_core::{ScopedStorage, TableFormat};

use crate::error::{CatalogError, Result};
use crate::metastore::publish::LOCATION_BEARING_TABLE_PROPERTIES;
use crate::writer::Table;

/// The answer to a registration over another table's files. It names neither
/// the table nor its owner.
const OVERLAP: &str = "table location overlaps the location of another table";

/// A folder or file that a table uses, as canonical path segments.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Place {
    /// Below the workspace's own storage prefix.
    Workspace(Vec<String>),
    /// Below the root of a bucket or container, named by provider and bucket.
    Bucket(String, Vec<String>),
}

impl Place {
    /// Whether `other` is this place or below it.
    fn contains(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Workspace(own), Self::Workspace(other)) => other.starts_with(own),
            (Self::Bucket(own_bucket, own), Self::Bucket(other_bucket, other)) => {
                own_bucket == other_bucket && other.starts_with(own)
            }
            _ => false,
        }
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.contains(other) || other.contains(self)
    }
}

/// A location split into its bucket, if it names one, and canonical segments.
struct Parsed {
    /// The bucket and the path in it. The path has fewer segments than
    /// `segments` when a URL names the bucket in its path.
    bucket: Option<(String, Vec<String>)>,
    segments: Vec<String>,
    /// The raw text has dot segments or control characters.
    irregular: bool,
}

fn parse(raw: &str) -> Parsed {
    let trimmed = raw.trim();
    let mut irregular = trimmed.contains(char::is_control);
    let text: String = trimmed.chars().filter(|ch| !ch.is_control()).collect();
    let (bucket, path) = match text.split_once("://") {
        Some((scheme, rest)) => {
            // A URL client stops the path at a query or fragment.
            let rest = rest.split(['?', '#']).next().unwrap_or_default();
            let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
            let authority = decode(bucket).to_lowercase();
            (Some((scheme.trim().to_lowercase(), authority)), path)
        }
        None => (None, text.as_str()),
    };
    let mut segments: Vec<String> = Vec::new();
    for segment in decode(path).replace('\\', "/").split('/') {
        match segment {
            "" => {}
            "." => irregular = true,
            ".." => {
                irregular = true;
                segments.pop();
            }
            name => segments.push(name.to_lowercase()),
        }
    }
    Parsed {
        bucket: bucket.map(|(scheme, authority)| bucket_of(&scheme, &authority, &segments)),
        segments,
        irregular,
    }
}

/// The provider-qualified bucket of a URL and the path in that bucket. All
/// arguments are in lower case.
fn bucket_of(scheme: &str, authority: &str, path: &[String]) -> (String, Vec<String>) {
    let whole = |name: String| (name, path.to_vec());
    // The first path segment names the bucket in path-style addresses.
    let in_path = |provider: &str| {
        path.split_first().map_or_else(
            || (provider.to_string(), Vec::new()),
            |(bucket, key)| (format!("{provider}{bucket}"), key.to_vec()),
        )
    };
    match scheme {
        "s3" | "s3a" | "s3n" => whole(format!("s3:{authority}")),
        "gs" | "gcs" => whole(format!("gs:{authority}")),
        "abfs" | "abfss" | "wasb" | "wasbs" => {
            let (container, host) = authority.split_once('@').unwrap_or((authority, ""));
            let account = host.split('.').next().unwrap_or_default();
            whole(format!("az:{account}/{container}"))
        }
        "http" | "https" => {
            let host = authority.rsplit('@').next().unwrap_or_default();
            let host = host.split(':').next().unwrap_or_default();
            if let Some(host) = host
                .strip_suffix(".amazonaws.com")
                .or_else(|| host.strip_suffix(".amazonaws.com.cn"))
            {
                if host == "s3" || host.starts_with("s3.") || host.starts_with("s3-") {
                    return in_path("s3:");
                }
                if let Some(end) = host.rfind(".s3").filter(|end| {
                    matches!(host.get(end + 3..), Some(rest) if rest.is_empty() || rest.starts_with(['.', '-']))
                }) {
                    return whole(format!("s3:{}", host.get(..end).unwrap_or_default()));
                }
            }
            if host == "storage.googleapis.com" {
                return in_path("gs:");
            }
            if let Some(bucket) = host.strip_suffix(".storage.googleapis.com") {
                return whole(format!("gs:{bucket}"));
            }
            if let Some(account) = host
                .strip_suffix(".blob.core.windows.net")
                .or_else(|| host.strip_suffix(".dfs.core.windows.net"))
            {
                return in_path(&format!("az:{account}/"));
            }
            whole(format!("http:{host}"))
        }
        _ => whole(format!("{scheme}:{authority}")),
    }
}

/// Decodes percent-encoding until nothing changes. Text that is not valid
/// encoding stays as it is. Each round shortens the text, so this ends.
fn decode(path: &str) -> String {
    let mut text = path.to_string();
    loop {
        let decoded = decode_once(&text);
        if decoded == text {
            return text;
        }
        text = decoded;
    }
}

fn decode_once(text: &str) -> String {
    let hex = |byte: Option<&u8>| {
        byte.and_then(|byte| char::from(*byte).to_digit(16))
            .and_then(|digit| u8::try_from(digit).ok())
    };
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(byte) = bytes.get(index) {
        let pair = (*byte == b'%')
            .then(|| hex(bytes.get(index + 1)).zip(hex(bytes.get(index + 2))))
            .flatten();
        if let Some((high, low)) = pair {
            decoded.push(high * 16 + low);
            index += 3;
        } else {
            decoded.push(*byte);
            index += 1;
        }
    }
    String::from_utf8(decoded).unwrap_or_else(|_| text.to_string())
}

/// The storage prefix of one workspace, as canonical segments.
///
/// An authority that is not rooted at one workspace has no workspace segment.
struct Scope(Vec<String>);

impl Scope {
    fn new(tenant: &str, workspace: Option<&str>) -> Self {
        let tenant = format!("tenant={tenant}").to_lowercase();
        let workspace = workspace.map(|id| format!("workspace={id}").to_lowercase());
        Self(std::iter::once(tenant).chain(workspace).collect())
    }

    fn of(storage: &ScopedStorage) -> Self {
        Self::new(storage.tenant_id(), Some(storage.workspace_id()))
    }

    /// Every place that a reader could take `location` for.
    fn places(&self, parsed: Parsed, bucket_ignored: bool) -> Vec<Place> {
        let Parsed {
            bucket, segments, ..
        } = parsed;
        let mut places = Vec::new();
        let below = segments
            .windows(self.0.len())
            .position(|window| window == self.0.as_slice())
            .and_then(|start| segments.get(start + self.0.len()..));
        if let Some(below) = below {
            places.push(Place::Workspace(below.to_vec()));
        } else if self.0.starts_with(&segments) {
            // Above the workspace: it contains every table.
            places.push(Place::Workspace(Vec::new()));
        }
        if bucket.is_none() || bucket_ignored {
            places.push(Place::Workspace(segments.clone()));
        }
        if let Some((bucket, key)) = bucket {
            places.push(Place::Bucket(bucket, key));
        }
        places
    }

    /// Refuses a location that no table should be registered at, whatever
    /// other tables there are.
    fn require_table_folder(&self, parsed: &Parsed) -> Result<()> {
        let refuse = |message: &str| {
            Err(CatalogError::Validation {
                message: message.to_string(),
            })
        };
        if parsed.irregular {
            return refuse(
                "a table location must not contain '.' or '..' segments or control characters",
            );
        }
        let other_scope = parsed
            .segments
            .iter()
            .position(|segment| segment.starts_with("tenant="))
            .and_then(|start| parsed.segments.get(start..))
            .is_some_and(|rest| !rest.starts_with(&self.0) || rest.len() == self.0.len());
        if parsed.segments.is_empty() || other_scope {
            return refuse("a table location must be a folder inside this workspace's storage");
        }
        Ok(())
    }
}

/// The files of one table.
struct TableFiles {
    id: String,
    places: Vec<Place>,
}

impl TableFiles {
    fn new(
        scope: &Scope,
        id: &str,
        location: Option<&str>,
        format: Option<&str>,
        properties: Option<&BTreeMap<String, String>>,
    ) -> Self {
        // An unknown stored format is compared in the strict way.
        let format = TableFormat::effective(format).unwrap_or(TableFormat::Delta);
        let bucket_ignored = format != TableFormat::Parquet;
        let mut places: Vec<Place> = location
            .into_iter()
            .chain(declared_paths(properties))
            .flat_map(|raw| scope.places(parse(raw), bucket_ignored))
            .collect();
        if location.is_none() || format == TableFormat::Delta {
            places.push(Place::Workspace(vec!["tables".into(), id.to_lowercase()]));
        }
        Self {
            id: id.to_string(),
            places,
        }
    }

    fn of_table(scope: &Scope, table: &Table) -> Self {
        Self::new(
            scope,
            &table.id,
            table.location.as_deref(),
            table.format.as_deref(),
            table.properties.as_ref(),
        )
    }

    fn overlap(&self, other: &Self) -> bool {
        self.places
            .iter()
            .any(|own| other.places.iter().any(|place| own.overlaps(place)))
    }
}

/// The paths other than its location that a table's properties send files to.
fn declared_paths(properties: Option<&BTreeMap<String, String>>) -> impl Iterator<Item = &str> {
    LOCATION_BEARING_TABLE_PROPERTIES
        .iter()
        .filter_map(move |key| properties?.get(*key).map(String::as_str))
}

/// Refuses `table` when it would share files with one of `existing`, which
/// must be the tables of the state that the registration commits on. A row
/// with the ID of `table` does not count.
pub(crate) fn require_separate_files(
    tenant: &str,
    workspace: Option<&str>,
    table: &Table,
    existing: impl IntoIterator<Item = Result<Table>>,
) -> Result<()> {
    let scope = Scope::new(tenant, workspace);
    let named = table.location.as_deref().into_iter();
    for raw in named.chain(declared_paths(table.properties.as_ref())) {
        scope.require_table_folder(&parse(raw))?;
    }
    let new = TableFiles::of_table(&scope, table);
    for other in existing {
        let other = TableFiles::of_table(&scope, &other?);
        if other.id != new.id && new.overlap(&other) {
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

/// Refuses a file that a caller names when it belongs to one of `tables`,
/// other than the table with the ID `except`.
///
/// # Errors
///
/// Returns the same conflict as a registration over another table's files, or
/// a validation error for a path that no table could have.
pub fn require_unclaimed_path(
    storage: &ScopedStorage,
    path: &str,
    tables: &[Table],
    except: Option<&str>,
) -> Result<()> {
    let scope = Scope::of(storage);
    let parsed = parse(path);
    scope.require_table_folder(&parsed)?;
    let places = scope.places(parsed, true);
    let claimed = tables
        .iter()
        .filter(|table| Some(table.id.as_str()) != except)
        .map(|table| TableFiles::of_table(&scope, table))
        .any(|table| {
            places
                .iter()
                .any(|path| table.places.iter().any(|place| place.overlaps(path)))
        });
    if claimed { Err(overlap()) } else { Ok(()) }
}

/// Whether `path` is `location` or below it for a table whose services ignore
/// the bucket, as Iceberg's do.
#[must_use]
pub fn is_inside_location(storage: &ScopedStorage, location: &str, path: &str) -> bool {
    let scope = Scope::of(storage);
    let (own, path) = (parse(location), parse(path));
    if path.irregular || own.segments.is_empty() {
        return false;
    }
    let same_bucket = match (&own.bucket, &path.bucket) {
        (Some((own, _)), Some((path, _))) => own == path,
        _ => true,
    };
    let own = scope.places(own, true);
    same_bucket
        && scope
            .places(path, true)
            .iter()
            .any(|path| own.iter().any(|own| own.contains(path)))
}

/// Pairs of table IDs that share files, for tables registered before the
/// catalog refused that.
#[must_use]
pub fn overlapping_tables(
    tenant: &str,
    workspace: &str,
    tables: &[Table],
) -> Vec<(String, String)> {
    let scope = Scope::new(tenant, Some(workspace));
    let files: Vec<TableFiles> = tables
        .iter()
        .map(|table| TableFiles::of_table(&scope, table))
        .collect();
    let mut pairs = Vec::new();
    for (index, one) in files.iter().enumerate() {
        for other in files.iter().skip(index + 1) {
            if one.overlap(other) {
                pairs.push((one.id.clone(), other.id.clone()));
            }
        }
    }
    pairs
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
        require_separate_files("acme", Some("prod"), new, existing.iter().cloned().map(Ok))
    }

    fn status(result: Result<()>) -> Option<u16> {
        result.err().and_then(|error| error.http_status_code())
    }

    #[test]
    fn one_folder_has_many_spellings() {
        let existing = [table("a", Some("s3://lake/raw/Orders"), "parquet")];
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
            let result = register(&table("b", Some(same), "parquet"), &existing);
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
            register(&table("b", Some(apart), "parquet"), &existing).expect(apart);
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
                &table("b", Some(url), "parquet"),
                &[table("a", Some(uri), "parquet")],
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
        assert_eq!(
            overlapping_tables("acme", "prod", &tables),
            vec![("a".to_string(), "c".to_string())]
        );
    }
}
