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
    fn mixed_scan_reports_every_file_and_fails() -> Result<(), Box<dyn std::error::Error>> {
        let corpus =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/metadata-corpus");
        let cases = [
            ("register-v3", "v3 metadata has no next-row-id"),
            (
                "register-schemaless",
                "No schema exists with the current schema id 0",
            ),
            (
                "commit-empty-summary",
                "snapshot 5 summary: missing field `operation`",
            ),
            ("create-unpartitioned", "ACCEPTED"),
        ];
        let paths = cases.map(|(name, _)| corpus.join(format!("{name}.metadata.json")));
        let control = corpus.join("create-unpartitioned.metadata.json");
        assert_eq!(
            scan(std::iter::once(control), &mut io::sink())?,
            ExitCode::SUCCESS
        );
        let mut output = Vec::new();
        assert_eq!(scan(paths.into_iter(), &mut output)?, ExitCode::FAILURE);
        let report = String::from_utf8(output)?;
        assert_eq!(report.lines().count(), cases.len());
        for (line, (name, expected)) in report.lines().zip(cases) {
            assert!(line.contains(name) && line.contains(expected), "{line}");
        }
        assert!(report.ends_with(
            "sha256=0fbf5ebf9202d249916aa9da7bc57cb15672a90a10ab2165609482216153e1aa ACCEPTED\n"
        ));
        Ok(())
    }
}
