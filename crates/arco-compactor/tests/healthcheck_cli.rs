//! `arco-compactor healthcheck` exit codes against real sockets.

// Test-target lint scope (#331): helpers signal failure by panicking.
#![allow(clippy::expect_used)]

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener};
use std::process::Command;
use std::thread;

fn spawn_status_server(status_line: &'static str) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind status server");
    let addr = listener.local_addr().expect("status server addr");
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request);
            let _ = write!(stream, "{status_line}\r\ncontent-length: 0\r\n\r\n");
        }
    });
    addr
}

fn closed_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.local_addr().expect("addr")
}

fn healthcheck(args: &[&str]) -> i32 {
    let output = Command::new(env!("CARGO_BIN_EXE_arco-compactor"))
        .env_clear()
        .arg("healthcheck")
        .args(args)
        .output()
        .expect("run arco-compactor healthcheck");
    output.status.code().expect("exit code")
}

#[test]
fn healthcheck_exits_zero_when_healthy() {
    let addr = spawn_status_server("HTTP/1.1 200 OK").to_string();
    assert_eq!(healthcheck(&["--addr", &addr]), 0);
    assert_eq!(healthcheck(&["--ready", "--addr", &addr]), 0);
}

#[test]
fn healthcheck_exits_one_when_unhealthy() {
    let addr = spawn_status_server("HTTP/1.1 503 Service Unavailable").to_string();
    assert_eq!(healthcheck(&["--ready", "--addr", &addr]), 1);
}

#[test]
fn healthcheck_exits_one_when_unreachable() {
    let port = closed_port().port().to_string();
    assert_eq!(healthcheck(&["--port", &port, "--timeout-secs", "2"]), 1);
}
