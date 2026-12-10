//! Dependency-free HTTP healthcheck probe behind the `healthcheck`
//! subcommands, so container images need no `curl`.
//!
//! Exit codes: 0 when the endpoint answers 2xx, 1 for any other status,
//! unreachable endpoints and timeouts, and [`USAGE_ERROR_EXIT_CODE`] (2) for
//! invalid arguments, matching `clap`.

use std::io::{self, Write as _};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::{Error, Result};

/// Default timeout for one healthcheck probe.
pub const DEFAULT_HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(3);

/// Exit code for invalid healthcheck arguments (the `clap` convention).
pub const USAGE_ERROR_EXIT_CODE: u8 = 2;

/// Largest status line the healthcheck probe reads before giving up.
const MAX_STATUS_LINE_BYTES: usize = 1024;

/// Which endpoint a healthcheck probes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeTarget {
    /// `GET /health` (liveness).
    Health,
    /// `GET /ready` (readiness).
    Ready,
}

impl ProbeTarget {
    /// Returns the request path.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::Health => "/health",
            Self::Ready => "/ready",
        }
    }
}

/// Parsed `healthcheck` subcommand arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthcheckArgs {
    /// `host:port` to connect to.
    pub addr: String,
    /// Endpoint to probe.
    pub target: ProbeTarget,
    /// Timeout covering connect, request and status line.
    pub timeout: Duration,
}

/// Usage text for the shared healthcheck flags.
pub const HEALTHCHECK_USAGE: &str =
    "healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs SECONDS]";

impl HealthcheckArgs {
    /// Default arguments probing `127.0.0.1:{port}/health`.
    #[must_use]
    pub fn local(port: u16) -> Self {
        Self {
            addr: format!("127.0.0.1:{port}"),
            target: ProbeTarget::Health,
            timeout: DEFAULT_HEALTHCHECK_TIMEOUT,
        }
    }

    /// Parses the flags that follow the `healthcheck` subcommand.
    ///
    /// Accepted flags: `--ready`, `--addr HOST:PORT`, `--port PORT` and
    /// `--timeout-secs SECONDS` (1 to 60). Without `--addr`, the probe targets
    /// `127.0.0.1` on `--port` or `default_port`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for unknown flags or bad values.
    pub fn parse<I>(args: I, default_port: u16) -> Result<Self>
    where
        I: IntoIterator<Item = String>,
    {
        let mut parsed = Self::local(default_port);
        let mut addr = None;
        let mut port = None;
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            match flag.as_str() {
                "--ready" => parsed.target = ProbeTarget::Ready,
                "--addr" => addr = Some(flag_value(&flag, args.next())?),
                "--port" => {
                    let raw = flag_value(&flag, args.next())?;
                    port = Some(raw.parse::<u16>().map_err(|_| {
                        Error::InvalidInput(format!("--port must be a port number, got {raw:?}"))
                    })?);
                }
                "--timeout-secs" => {
                    let raw = flag_value(&flag, args.next())?;
                    let seconds = raw
                        .parse::<u64>()
                        .ok()
                        .filter(|seconds| (1..=60).contains(seconds))
                        .ok_or_else(|| {
                            Error::InvalidInput(format!(
                                "--timeout-secs must be between 1 and 60, got {raw:?}"
                            ))
                        })?;
                    parsed.timeout = Duration::from_secs(seconds);
                }
                other => {
                    return Err(Error::InvalidInput(format!(
                        "unknown healthcheck argument {other:?}; usage: {HEALTHCHECK_USAGE}"
                    )));
                }
            }
        }
        match (addr, port) {
            (Some(_), Some(_)) => {
                return Err(Error::InvalidInput(
                    "--addr and --port are mutually exclusive".to_string(),
                ));
            }
            (Some(addr), None) => parsed.addr = addr,
            (None, Some(port)) => parsed.addr = format!("127.0.0.1:{port}"),
            (None, None) => {}
        }
        Ok(parsed)
    }
}

fn flag_value(flag: &str, value: Option<String>) -> Result<String> {
    value
        .filter(|value| !value.starts_with("--"))
        .ok_or_else(|| Error::InvalidInput(format!("{flag} requires a value")))
}

/// Result of one healthcheck probe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// The endpoint answered with a 2xx status.
    Healthy {
        /// HTTP status code.
        status: u16,
    },
    /// The endpoint answered with a non-2xx status.
    Unhealthy {
        /// HTTP status code.
        status: u16,
    },
    /// No HTTP status was received (refused, timed out, malformed).
    Unreachable {
        /// Human-readable cause.
        reason: String,
    },
}

impl ProbeOutcome {
    /// Process exit code for this outcome: 0 when healthy, 1 otherwise.
    #[must_use]
    pub const fn exit_code(&self) -> u8 {
        match self {
            Self::Healthy { .. } => 0,
            Self::Unhealthy { .. } | Self::Unreachable { .. } => 1,
        }
    }
}

/// Sends `GET {path}` to `addr` over plain HTTP/1.1 and classifies the status.
///
/// The probe reads only the status line. `timeout` bounds the whole exchange.
pub async fn probe(addr: &str, path: &str, timeout: Duration) -> ProbeOutcome {
    match tokio::time::timeout(timeout, probe_status(addr, path)).await {
        Ok(Ok(status)) if (200..300).contains(&status) => ProbeOutcome::Healthy { status },
        Ok(Ok(status)) => ProbeOutcome::Unhealthy { status },
        Ok(Err(error)) => ProbeOutcome::Unreachable {
            reason: error.to_string(),
        },
        Err(_) => ProbeOutcome::Unreachable {
            reason: format!("no response within {}s", timeout.as_secs_f32()),
        },
    }
}

/// Runs the probe described by `args`, writes one status line to stdout
/// (healthy) or stderr (otherwise), and returns the exit code.
pub async fn run_healthcheck(args: &HealthcheckArgs) -> u8 {
    let path = args.target.path();
    let outcome = probe(&args.addr, path, args.timeout).await;
    let line = match &outcome {
        ProbeOutcome::Healthy { status } => format!("healthy: GET {path} -> {status}"),
        ProbeOutcome::Unhealthy { status } => format!("unhealthy: GET {path} -> {status}"),
        ProbeOutcome::Unreachable { reason } => {
            format!("unreachable: GET {path} at {}: {reason}", args.addr)
        }
    };
    let written = if outcome.exit_code() == 0 {
        writeln!(io::stdout().lock(), "{line}")
    } else {
        writeln!(io::stderr().lock(), "{line}")
    };
    // The exit code carries the result; a closed stdio stream must not change it.
    drop(written);
    outcome.exit_code()
}

async fn probe_status(addr: &str, path: &str) -> io::Result<u16> {
    let mut stream = TcpStream::connect(addr).await?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nUser-Agent: arco-healthcheck\r\nAccept: */*\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    let mut response = Vec::with_capacity(128);
    let mut chunk = [0_u8; 256];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        response.extend(chunk.iter().take(read));
        if response.windows(2).any(|window| window == b"\r\n")
            || response.len() >= MAX_STATUS_LINE_BYTES
        {
            break;
        }
    }
    parse_status_line(&response)
}

fn parse_status_line(response: &[u8]) -> io::Result<u16> {
    let malformed = || io::Error::new(io::ErrorKind::InvalidData, "malformed HTTP status line");
    let end = response
        .windows(2)
        .position(|window| window == b"\r\n")
        .ok_or_else(malformed)?;
    let line = response
        .get(..end)
        .and_then(|line| std::str::from_utf8(line).ok())
        .ok_or_else(malformed)?;
    let mut parts = line.split(' ');
    if !parts
        .next()
        .is_some_and(|version| version.starts_with("HTTP/1."))
    {
        return Err(malformed());
    }
    parts
        .next()
        .and_then(|status| status.parse::<u16>().ok())
        .filter(|status| (100..600).contains(status))
        .ok_or_else(malformed)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use tokio::net::TcpListener;

    use super::*;

    async fn spawn_status_server(status_line: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0_u8; 512];
                let _ = stream.read(&mut buf).await;
                let response = format!("{status_line}\r\ncontent-length: 0\r\n\r\n");
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        addr.to_string()
    }

    async fn closed_port_addr() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        addr.to_string()
    }

    #[tokio::test]
    async fn probe_classifies_healthy_unhealthy_and_unreachable() {
        let timeout = Duration::from_secs(2);
        let healthy = spawn_status_server("HTTP/1.1 200 OK").await;
        let unhealthy = spawn_status_server("HTTP/1.1 503 Service Unavailable").await;
        let malformed = spawn_status_server("SSH-2.0-OpenSSH").await;
        let closed = closed_port_addr().await;

        let outcome = probe(&healthy, "/health", timeout).await;
        assert_eq!(outcome, ProbeOutcome::Healthy { status: 200 });
        assert_eq!(outcome.exit_code(), 0);

        let outcome = probe(&unhealthy, "/ready", timeout).await;
        assert_eq!(outcome, ProbeOutcome::Unhealthy { status: 503 });
        assert_eq!(outcome.exit_code(), 1);

        let outcome = probe(&closed, "/health", timeout).await;
        assert!(matches!(outcome, ProbeOutcome::Unreachable { .. }));
        assert_eq!(outcome.exit_code(), 1);

        let outcome = probe(&malformed, "/health", timeout).await;
        assert!(matches!(outcome, ProbeOutcome::Unreachable { .. }));
        assert_eq!(outcome.exit_code(), 1);
    }

    #[tokio::test]
    async fn probe_times_out_against_a_silent_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let started = Instant::now();
        let outcome = probe(&addr, "/health", Duration::from_millis(200)).await;
        assert!(
            matches!(&outcome, ProbeOutcome::Unreachable { reason } if reason.contains("no response")),
            "{outcome:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        drop(listener);
    }

    #[tokio::test]
    async fn run_healthcheck_returns_probe_exit_codes() {
        let mut args = HealthcheckArgs::local(1);
        args.timeout = Duration::from_secs(2);

        args.addr = spawn_status_server("HTTP/1.1 204 No Content").await;
        assert_eq!(run_healthcheck(&args).await, 0);

        args.addr = spawn_status_server("HTTP/1.1 500 Internal Server Error").await;
        assert_eq!(run_healthcheck(&args).await, 1);

        args.addr = closed_port_addr().await;
        assert_eq!(run_healthcheck(&args).await, 1);
    }

    #[test]
    fn healthcheck_args_default_to_local_health() {
        let args = HealthcheckArgs::parse(Vec::new(), 8081).unwrap();
        assert_eq!(args, HealthcheckArgs::local(8081));
        assert_eq!(args.addr, "127.0.0.1:8081");
        assert_eq!(args.target, ProbeTarget::Health);
    }

    #[test]
    fn healthcheck_args_parse_every_flag() {
        let args = HealthcheckArgs::parse(
            ["--ready", "--port", "9000", "--timeout-secs", "5"].map(String::from),
            8080,
        )
        .unwrap();
        assert_eq!(args.addr, "127.0.0.1:9000");
        assert_eq!(args.target, ProbeTarget::Ready);
        assert_eq!(args.timeout, Duration::from_secs(5));

        let args =
            HealthcheckArgs::parse(["--addr", "10.0.0.5:9464"].map(String::from), 8080).unwrap();
        assert_eq!(args.addr, "10.0.0.5:9464");
    }

    #[test]
    fn healthcheck_args_reject_bad_input() {
        for args in [
            vec!["--bogus"],
            vec!["--port"],
            vec!["--port", "70000"],
            vec!["--timeout-secs", "0"],
            vec!["--timeout-secs", "61"],
            vec!["--addr", "--ready"],
            vec!["--addr", "127.0.0.1:1", "--port", "2"],
        ] {
            let parsed = HealthcheckArgs::parse(args.iter().map(ToString::to_string), 8080);
            assert!(parsed.is_err(), "{args:?} should be rejected");
        }
    }

    #[test]
    fn status_line_parser_requires_http1_and_a_status_code() {
        assert_eq!(parse_status_line(b"HTTP/1.1 200 OK\r\n").unwrap(), 200);
        assert_eq!(parse_status_line(b"HTTP/1.0 503\r\n").unwrap(), 503);
        assert!(parse_status_line(b"HTTP/1.1 200 OK").is_err());
        assert!(parse_status_line(b"HTTP/2 200\r\n").is_err());
        assert!(parse_status_line(b"HTTP/1.1 abc\r\n").is_err());
        assert!(parse_status_line(b"HTTP/1.1 999\r\n").is_err());
    }
}
