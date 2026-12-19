#![allow(dead_code, clippy::unwrap_used, clippy::indexing_slicing)]
//! Scripted loopback HTTP fixture for `object_store` transport contracts.
//!
//! It binds a numeric loopback port, records each request line it serves, and
//! answers from a fixed script (the last reply repeats). No provider is contacted.

use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

pub struct Server {
    pub endpoint: String,
    lines: Arc<Mutex<Vec<String>>>,
    raw: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Server {
    /// Full requests (headers and body) served so far, for wire-level assertions.
    pub fn raw_requests(&self) -> Vec<String> {
        self.raw.lock().unwrap().clone()
    }

    /// Request lines served so far, e.g. `DELETE /bucket/key HTTP/1.1`.
    pub fn requests(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Builds a complete HTTP/1.1 reply that closes the connection.
pub fn reply(status: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

pub async fn start(replies: Vec<Vec<u8>>) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let lines = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&lines);
    let raw = Arc::new(Mutex::new(Vec::new()));
    let seen_raw = Arc::clone(&raw);
    let task = tokio::spawn(async move {
        let mut index = 0;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let request = read_request(&mut socket).await;
            let line = request.lines().next().unwrap_or_default().to_owned();
            seen.lock().unwrap().push(line);
            seen_raw.lock().unwrap().push(request);
            let answer = &replies[index.min(replies.len() - 1)];
            index += 1;
            let _ = socket.write_all(answer).await;
            let _ = socket.shutdown().await;
        }
    });
    Server {
        endpoint,
        lines,
        raw,
        task,
    }
}

async fn read_request(socket: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        let read = socket.read(&mut chunk).await.unwrap_or(0);
        if read == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..read]);
        if let Some(end) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() >= end + 4 + length {
                break;
            }
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}
