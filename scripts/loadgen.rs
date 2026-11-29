//! Minimal HTTP load generator for nonodb, over the Unix socket.
//!
//! Python clients are GIL-bound: one `httpx` request costs ~0.6 ms of client
//! CPU, which caps a whole benchmark at ~1.5k requests/s regardless of what the
//! daemon does. This tool measures the server: raw HTTP/1.1 on a kept-alive
//! socket, one thread per connection, no dependencies.
//!
//! ```bash
//! rustc -O scripts/loadgen.rs -o /tmp/loadgen
//! NONODB_DATA=/var/tmp/bench NONODB_SOCK=/var/tmp/bench/nonodb.sock \
//!     target/release/nonodb-daemon &
//! /tmp/loadgen /var/tmp/bench/nonodb.sock 16 3000        # 16 conns x 3000 inserts
//! /tmp/loadgen /var/tmp/bench/nonodb.sock 16 3000 100    # 100-byte padding
//! /tmp/loadgen /var/tmp/bench/nonodb.sock 16 3000 100 relaxed
//! ```
//!
//! Modes:
//!
//! * `produce` (default) - `insert` or, with a batch size, `insert_many`.
//! * `drain` - claims batches from a consumer group with `watch` and commits
//!   them, i.e. what a real consumer does.
//!
//! Compare against `streams_bench.py` on the same host: the gap is the client.
//! Compare against `kafka-producer-perf-test.sh` / `redis-benchmark` to compare
//! servers rather than clients.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

struct Reply {
    text: Vec<u8>,
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn field(text: &str, prefix: &str, suffix: &str) -> Option<String> {
    let start = text.find(prefix)? + prefix.len();
    let rest = &text[start..];
    let end = rest.find(suffix)?;
    Some(rest[..end].to_string())
}

/// Reads a numeric field by scanning digits after `prefix`, so it does not care
/// whether the value is followed by `,`, `}` or `]`.
fn number(text: &str, prefix: &str) -> Option<u64> {
    let start = text.find(prefix)? + prefix.len();
    let digits: String = text[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

/// Counts delivered events: `to_seq - from_seq + 1`, or zero for an empty batch.
fn claimed_events(text: &str) -> u64 {
    let from = number(text, "\"from_seq\":");
    let to = number(text, "\"to_seq\":");
    match (from, to) {
        (Some(from), Some(to)) if to >= from => to - from + 1,
        _ => 0,
    }
}

fn one_request(sock: &mut UnixStream, body: &str) -> Reply {
    let request = format!(
        "POST /v1/exec HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    sock.write_all(request.as_bytes()).expect("write request");
    let mut reader = BufReader::new(sock.try_clone().expect("clone socket"));
    let mut line = String::new();
    let mut length = 0usize;
    loop {
        line.clear();
        if reader.read_line(&mut line).expect("read header") == 0 {
            panic!("connection closed by the daemon");
        }
        let trimmed = line.trim_end();
        if trimmed.is_empty() {
            break;
        }
        if let Some(value) = trimmed.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body).expect("read body");
    if find_subslice(&body, b"\"ok\":false").is_some() {
        let text = String::from_utf8_lossy(&body).to_string();
        panic!("daemon rejected the request: {}", text);
    }
    Reply { text: body }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!(
            "usage: loadgen <socket> <threads> <requests> [padding] [durability] [batch] [mode] [group]"
        );
        std::process::exit(2);
    }
    let socket = args[1].clone();
    let threads: usize = args[2].parse().expect("threads");
    let per_thread: usize = args[3].parse().expect("requests");
    let padding: usize = args.get(4).map(|v| v.parse().expect("padding")).unwrap_or(100);
    let durability = args.get(5).cloned().unwrap_or_else(|| "full".into());
    let batch: usize = args.get(6).map(|v| v.parse().expect("batch")).unwrap_or(1);
    let mode = args.get(7).cloned().unwrap_or_else(|| "produce".into());
    let group = args.get(8).cloned().unwrap_or_else(|| "loadgen".into());
    // How `_id` is produced:
    //   `auto` (default) - omit it and let the writer decide: a UUID v4 for a
    //           plain collection, an offset-derived 26-char id in a stream.
    //   `uuid`  - send an explicit random UUID, i.e. what clients used to get
    //           and what the server used to generate; the reproducible "before"
    //           for write-amplification measurements.
    //   `seq`   - send an explicit monotonic 16-hex id, i.e. a client doing the
    //           right thing by hand.
    let id_mode = args.get(9).cloned().unwrap_or_else(|| "auto".into());

    let durability = Arc::new(durability);
    let mode = Arc::new(mode);
    let group = Arc::new(group);
    let id_mode = Arc::new(id_mode);
    let done = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut handles = Vec::new();
    for thread in 0..threads {
        let socket = socket.clone();
        let done = done.clone();
        let durability = durability.clone();
        let mode = mode.clone();
        let group = group.clone();
        let id_mode = id_mode.clone();
        handles.push(std::thread::spawn(move || {
            let mut stream = UnixStream::connect(&socket).expect("connect");
            let pad = "x".repeat(padding);
            // `seq` mode needs a unique `_id` per document across the whole run,
            // so the body is built per request instead of once per thread.
            let body_for = |request: usize, docs_in_request: usize| -> String {
                let mut counter = thread as u64 + 1;
                let mut id_of = |i: usize| -> String {
                    match id_mode.as_str() {
                        "auto" => String::new(),
                        "seq" => {
                            let serial = (thread as u64) * 1_000_000_000
                                + (request as u64) * (batch as u64)
                                + i as u64;
                            format!("\"_id\":\"{serial:016x}\",")
                        }
                        _ => {
                            // UUID-shaped and unique per document (the tail is
                            // the serial, the head is scrambled), so the run keeps
                            // going while every key still lands in a random leaf.
                            let serial = (thread as u64) * 1_000_000_000
                                + (request as u64) * (batch as u64)
                                + i as u64;
                            counter = counter
                                .wrapping_mul(6364136223846793005)
                                .wrapping_add(1442695040888963407);
                            let mut seed = counter ^ (serial.wrapping_mul(0x9E37_79B9_7F4A_7C15));
                            seed ^= seed >> 33;
                            seed = seed.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
                            seed ^= seed >> 33;
                            format!(
                                "\"_id\":\"{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}\",",
                                (seed >> 32) as u32,
                                (seed >> 16) as u16,
                                seed as u16 & 0x0fff,
                                (seed >> 48) as u16 & 0x0fff,
                                serial & 0xffff_ffff_ffff
                            )
                        }
                    }
                };
                if docs_in_request > 1 {
                    let docs: Vec<String> = (0..docs_in_request)
                        .map(|i| format!("{{{}\"i\":{i},\"pad\":\"{pad}\"}}", id_of(i)))
                        .collect();
                    format!(
                        "{{\"op\":\"insert_many\",\"coll\":\"plain\",\"docs\":[{}],\"durability\":\"{durability}\"}}",
                        docs.join(",")
                    )
                } else {
                    format!(
                        "{{\"op\":\"insert\",\"coll\":\"plain\",\"doc\":{{{}\"i\":{thread},\"pad\":\"{pad}\"}},\"durability\":\"{durability}\"}}",
                        id_of(0)
                    )
                }
            };
            let body = body_for(0, batch);
            let drain = mode.as_str() == "drain";
            for request in 0..per_thread {
                if drain {
                    let watch = format!(
                        "{{\"op\":\"watch\",\"coll\":\"plain\",\"mode\":\"group\",\"group\":\"{group}\",\"member\":\"c{thread}\",\"limit\":{batch},\"timeout_ms\":100}}"
                    );
                    let reply = one_request(&mut stream, &watch);
                    let text = String::from_utf8_lossy(&reply.text).to_string();
                    let claimed = claimed_events(&text);
                    if claimed == 0 {
                        if std::env::var_os("LOADGEN_DEBUG").is_some() {
                            eprintln!("empty batch: {text}");
                        }
                        break;
                    }
                    if let Some(lease) = field(&text, "\"lease_id\":\"", "\"") {
                        let to = number(&text, "\"to_seq\":")
                            .expect("to_seq in a claimed batch");
                        let commit = format!(
                            "{{\"op\":\"commit_stream_group\",\"coll\":\"plain\",\"group\":\"{group}\",\"seq\":{to},\"lease_id\":\"{lease}\"}}"
                        );
                        one_request(&mut stream, &commit);
                    }
                    done.fetch_add(claimed as u64, Ordering::Relaxed);
                } else if id_mode.as_str() != "auto" {
                    one_request(&mut stream, &body_for(request, batch));
                    done.fetch_add(batch as u64, Ordering::Relaxed);
                } else {
                    one_request(&mut stream, &body);
                    done.fetch_add(batch as u64, Ordering::Relaxed);
                }
            }
        }));
    }
    for handle in handles {
        handle.join().expect("client thread");
    }
    let elapsed = start.elapsed().as_secs_f64();
    let requests = done.load(Ordering::Relaxed) as f64;
    println!(
        "{threads} connections x {per_thread}: {:.0} requests/s ({:.3} ms/request)",
        requests / elapsed,
        elapsed * 1000.0 / requests
    );
}
