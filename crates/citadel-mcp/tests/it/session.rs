//! Runs the real `citadeldb-mcp` binary over stdio for the integration tests.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, Stdio};

use serde_json::Value;

/// Serve a throwaway encrypted database with `arguments` and exchange `requests` one at a time.
/// Each response is read before the next request is sent: end of input cancels pending work.
pub fn run(arguments: &[&str], requests: &str) -> Vec<Value> {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("mcp.cdl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args(["--db", db.to_str().unwrap(), "--region", "demo"])
        .args(arguments)
        .env("CITADEL_KEY", "integration-test")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn citadeldb-mcp");
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut responses = Vec::new();
    for line in requests.lines().filter(|line| !line.trim().is_empty()) {
        writeln!(stdin, "{line}").unwrap();
        stdin.flush().unwrap();

        let request: Value = serde_json::from_str(line).expect("request is valid JSON");
        let Some(expected_id) = request.get("id") else {
            continue;
        };
        let mut response_line = String::new();
        assert_ne!(
            stdout.read_line(&mut response_line).unwrap(),
            0,
            "server closed before answering request {expected_id}"
        );
        let response: Value =
            serde_json::from_str(response_line.trim()).expect("stdout line is valid JSON-RPC");
        assert_eq!(
            response.get("id"),
            Some(expected_id),
            "a notification produced a response or responses were mis-correlated: {response}"
        );
        responses.push(response);
    }
    drop(stdin);

    let mut trailing = String::new();
    stdout.read_to_string(&mut trailing).unwrap();
    assert!(
        trailing.trim().is_empty(),
        "notification unexpectedly produced a response: {trailing}"
    );
    let status = child.wait().expect("wait for citadeldb-mcp");
    assert!(status.success(), "citadeldb-mcp exited with {:?}", status);
    responses
}
