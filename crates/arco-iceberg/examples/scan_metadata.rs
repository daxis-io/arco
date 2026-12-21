//! Check local, uncompressed Iceberg metadata JSON files with the locked reader.

#[path = "../tests/support/metadata_reader.rs"]
mod metadata_reader;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use sha2::{Digest, Sha256};

fn main() -> io::Result<ExitCode> {
    let mut paths = std::env::args_os().skip(1).peekable();
    if paths.peek().is_none() {
        writeln!(io::stderr(), "Usage: scan_metadata FILE [FILE ...]")?;
        return Ok(ExitCode::FAILURE);
    }
    scan(paths.map(PathBuf::from), &mut io::stdout().lock())
}

fn read_file(path: &Path) -> io::Result<Vec<u8>> {
    if !path.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular file",
        ));
    }
    std::fs::read(path)
}

#[allow(
    clippy::unnecessary_debug_formatting,
    reason = "escape paths so each report occupies one line"
)]
fn scan(paths: impl Iterator<Item = PathBuf>, output: &mut impl Write) -> io::Result<ExitCode> {
    let mut status = ExitCode::SUCCESS;
    for path in paths {
        let bytes = match read_file(&path) {
            Ok(bytes) => bytes,
            Err(err) => {
                writeln!(output, "{path:?} UNREADABLE {err}")?;
                status = ExitCode::FAILURE;
                continue;
            }
        };
        let digest = Sha256::digest(&bytes);
        match metadata_reader::read_metadata(&bytes) {
            Ok(_) => writeln!(output, "{path:?} sha256={digest:x} ACCEPTED")?,
            Err(reason) => {
                writeln!(output, "{path:?} sha256={digest:x} REFUSED {reason:?}")?;
                status = ExitCode::FAILURE;
            }
        }
    }
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(
        clippy::unnecessary_debug_formatting,
        reason = "expect the CLI's escaped paths"
    )]
    fn frozen_corpus_reports_are_reproducible() -> Result<(), Box<dyn std::error::Error>> {
        let corpus =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/metadata-corpus");
        let mut paths: Vec<_> = std::fs::read_dir(&corpus)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<io::Result<_>>()?;
        paths.retain(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        });
        paths.sort();
        assert_eq!(paths.len(), 21);

        let mut expected = Vec::new();
        let mut refused = 0;
        for path in &paths {
            let digest = Sha256::digest(std::fs::read(path)?);
            let reason = match path.file_name().and_then(std::ffi::OsStr::to_str) {
                Some("commit-upgrade-to-v3.metadata.json" | "register-v3.metadata.json") => {
                    Some("v3 metadata has no next-row-id; it parses once one is added")
                }
                Some("register-schemaless.metadata.json") => {
                    Some("DataInvalid => No schema exists with the current schema id 0.")
                }
                Some("commit-empty-summary.metadata.json") => {
                    Some("snapshot 5 summary: missing field `operation`")
                }
                _ => None,
            };
            if let Some(reason) = reason {
                refused += 1;
                writeln!(expected, "{path:?} sha256={digest:x} REFUSED {reason:?}")?;
            } else {
                writeln!(expected, "{path:?} sha256={digest:x} ACCEPTED")?;
            }
        }
        assert_eq!(refused, 4);

        for _ in 0..2 {
            let mut output = Vec::new();
            assert_eq!(scan(paths.iter().cloned(), &mut output)?, ExitCode::FAILURE);
            assert_eq!(String::from_utf8(output)?, std::str::from_utf8(&expected)?);
        }

        let control = corpus.join("create-unpartitioned.metadata.json");
        let mut output = Vec::new();
        assert_eq!(
            scan(std::iter::once(control), &mut output)?,
            ExitCode::SUCCESS
        );
        assert!(String::from_utf8(output)?.ends_with(
            "sha256=0fbf5ebf9202d249916aa9da7bc57cb15672a90a10ab2165609482216153e1aa ACCEPTED\n"
        ));
        Ok(())
    }
}
