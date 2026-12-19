//! Opt-in probe: a hot-cell read projection of one Arco catalog table-name
//! lookup, held in a `BTreeMap` and in SlateDB 0.16.0, that answers only
//! when its watermark proves it may and otherwise falls back to the exact
//! Arco read at the requested `StateToken`.
//!
//! This is an experiment, not a product surface. See `README.md` for what it
//! does and does not show.

pub mod attached_writer;
pub mod backend;
pub mod catalog_journal;
pub mod journal;
pub mod keys;
pub mod oracle;
pub mod projection;
pub mod sealed_wal;
pub mod writer;

use std::{fmt, time::Duration};

/// Parses a deterministic nondecreasing arrival trace for the opt-in writer
/// comparison. An omitted trace means all callers are released immediately.
pub fn parse_arrival_trace(
    count: usize,
    encoded: Option<&str>,
) -> Result<Vec<Duration>, ProbeError> {
    let Some(encoded) = encoded else {
        return Ok(vec![Duration::ZERO; count]);
    };
    let values = encoded
        .split(',')
        .map(|value| {
            value.parse::<u64>().map_err(|error| {
                ProbeError::Invariant(format!("invalid arrival offset {value:?}: {error}"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if values.len() != count {
        return Err(ProbeError::Invariant(format!(
            "arrival trace contains {} offsets for {count} mutations",
            values.len()
        )));
    }
    if values.windows(2).any(|pair| pair[1] < pair[0]) {
        return Err(ProbeError::Invariant(
            "arrival trace offsets must be nondecreasing".to_string(),
        ));
    }
    Ok(values.into_iter().map(Duration::from_micros).collect())
}

/// Probe error.
#[derive(Debug)]
pub enum ProbeError {
    /// An Arco catalog or state-store error.
    Arco(arco_catalog::CatalogError),
    /// An Arco core (storage scope) error.
    Core(arco_core::Error),
    /// A SlateDB error.
    SlateDb(slatedb::Error),
    /// An advance was not contiguous with the watermark. The projection was
    /// marked for rebuild before this was returned.
    Gap(String),
    /// The projection is marked for rebuild and refuses advances.
    NeedsRebuild,
    /// A validation or consistency failure.
    Invariant(String),
    /// A conditional HEAD publication lost to another writer.
    CasConflict(String),
    /// The bounded journal or selected read path needs maintenance.
    Backpressure(String),
}

impl fmt::Display for ProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Arco(error) => write!(f, "arco: {error}"),
            Self::Core(error) => write!(f, "arco-core: {error}"),
            Self::SlateDb(error) => write!(f, "slatedb: {error}"),
            Self::Gap(message) => write!(f, "revision gap: {message}"),
            Self::NeedsRebuild => f.write_str("projection needs an atomic rebuild"),
            Self::Invariant(message) => write!(f, "invariant: {message}"),
            Self::CasConflict(message) => write!(f, "CAS conflict: {message}"),
            Self::Backpressure(message) => write!(f, "backpressure: {message}"),
        }
    }
}

impl std::error::Error for ProbeError {}

impl From<arco_catalog::CatalogError> for ProbeError {
    fn from(error: arco_catalog::CatalogError) -> Self {
        Self::Arco(error)
    }
}

impl From<arco_core::Error> for ProbeError {
    fn from(error: arco_core::Error) -> Self {
        Self::Core(error)
    }
}

impl From<slatedb::Error> for ProbeError {
    fn from(error: slatedb::Error) -> Self {
        Self::SlateDb(error)
    }
}
