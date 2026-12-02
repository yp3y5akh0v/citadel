//! Several real `citadeldb-mcp` processes serve one vault: the first holds it, the others
//! join it, and one of them takes over when the holder leaves.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use serde_json::{json, Value};

struct Server {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl Server {
    fn start(db: &Path, passphrase: &str, options: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
            .args(["--db", db.to_str().unwrap(), "--embedder", "mock"])
            .args(options)
            .env("CITADEL_KEY", passphrase)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn citadeldb-mcp");
        Self {
            stdin: child.stdin.take().unwrap(),
            stdout: BufReader::new(child.stdout.take().unwrap()),
            child,
            next_id: 0,
        }
    }

    /// A server whose client has completed the initialize handshake.
    fn initialized(db: &Path) -> Self {
        let mut server = Self::start(db, "shared-vault", &[]);
        let answer = server.request(
            "initialize",
            json!({"protocolVersion": "2025-11-25", "capabilities": {},
                   "clientInfo": {"name": "shared-vault-test", "version": "1.0.0"}}),
        );
        assert_eq!(answer["result"]["serverInfo"]["name"], "citadel-mem");
        writeln!(
            server.stdin,
            r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
        )
        .unwrap();
        server
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let request =
            json!({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params});
        writeln!(self.stdin, "{request}").unwrap();
        self.stdin.flush().unwrap();
        let mut line = String::new();
        assert_ne!(
            self.stdout.read_line(&mut line).unwrap(),
            0,
            "the server closed before answering {method}"
        );
        let answer: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(answer["id"], self.next_id, "{answer}");
        answer
    }

    fn call(&mut self, tool: &str, arguments: Value) -> Value {
        let answer = self.request("tools/call", json!({"name": tool, "arguments": arguments}));
        assert_eq!(answer["result"]["isError"], false, "{answer}");
        answer["result"]["structuredContent"].clone()
    }

    fn recalled(&mut self, query: &str) -> Vec<String> {
        self.call("mem_recall", json!({"query": query}))["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["text"].as_str().unwrap().to_string())
            .collect()
    }

    /// End the client; the exit status and everything the server wrote to stderr.
    fn close(self) -> (bool, String) {
        let Self {
            mut child, stdin, ..
        } = self;
        drop(stdin);
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        (child.wait().unwrap().success(), stderr)
    }

    /// End the process without warning, as a crash would.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

#[test]
fn a_joined_process_takes_over_a_holder_that_was_killed() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let holder = Server::initialized(&db);
    let mut joined = Server::initialized(&db);
    joined.call(
        "mem_remember",
        json!({"text": "the build cache lives in target-ci"}),
    );

    holder.kill();

    assert_eq!(
        joined.recalled("build cache"),
        ["the build cache lives in target-ci"]
    );
    let (succeeded, stderr) = joined.close();
    assert!(succeeded, "{stderr}");
    assert!(
        !stderr.contains("left in order"),
        "a killed holder gives no notice: {stderr}"
    );
    assert!(stderr.contains("serving region"), "{stderr}");
}

#[test]
fn a_second_process_serves_the_vault_the_first_one_holds() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let mut holder = Server::initialized(&db);
    let mut joined = Server::initialized(&db);

    joined.call(
        "mem_remember",
        json!({"text": "the deploy command is task deploy"}),
    );
    assert_eq!(
        holder.recalled("deploy command"),
        ["the deploy command is task deploy"],
        "both processes serve one engine"
    );

    let (succeeded, stderr) = joined.close();
    assert!(succeeded, "{stderr}");
    assert!(
        stderr.contains("joined the process that serves"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("serving region"),
        "a joined process opens no vault: {stderr}"
    );
    let (succeeded, stderr) = holder.close();
    assert!(succeeded, "{stderr}");
    assert!(
        !dir.path().join("memory.cdl.citadel-serve").exists(),
        "a holder withdraws its endpoint when it leaves"
    );
}

#[test]
fn a_joined_process_takes_the_vault_over_when_the_holder_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let holder = Server::initialized(&db);
    let mut joined = Server::initialized(&db);
    joined.call(
        "mem_remember",
        json!({"text": "the staging host is stage-7"}),
    );

    let (succeeded, stderr) = holder.close();
    assert!(succeeded, "{stderr}");

    assert_eq!(
        joined.recalled("staging host"),
        ["the staging host is stage-7"],
        "the session continues without a new handshake"
    );
    let mut later = Server::initialized(&db);
    assert_eq!(
        later.recalled("staging host"),
        ["the staging host is stage-7"]
    );

    let (succeeded, stderr) = later.close();
    assert!(succeeded, "{stderr}");
    assert!(
        stderr.contains("joined the process that serves"),
        "{stderr}"
    );
    let (succeeded, stderr) = joined.close();
    assert!(succeeded, "{stderr}");
    assert!(
        stderr.contains("left in order"),
        "the holder answered what it had read before it left: {stderr}"
    );
    assert!(
        stderr.contains("serving region"),
        "the joined process became the holder: {stderr}"
    );
}

#[test]
fn a_process_with_another_passphrase_is_turned_away() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let holder = Server::initialized(&db);

    let (succeeded, stderr) = Server::start(&db, "another-passphrase", &[]).close();
    assert!(!succeeded);
    assert!(
        stderr.contains("do not hold the same passphrase"),
        "{stderr}"
    );

    let (succeeded, stderr) = holder.close();
    assert!(succeeded, "{stderr}");
}

#[test]
fn a_process_started_with_other_options_is_turned_away() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let holder = Server::initialized(&db);

    let (succeeded, stderr) = Server::start(&db, "shared-vault", &["--region", "notes"]).close();
    assert!(!succeeded);
    assert!(
        stderr.contains("already served with a different --region"),
        "{stderr}"
    );

    let (succeeded, stderr) = holder.close();
    assert!(succeeded, "{stderr}");
}

#[test]
fn a_vault_held_by_a_program_that_does_not_serve_it_stays_locked() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let held = citadel::DatabaseBuilder::new(&db)
        .passphrase(b"shared-vault")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create()
        .unwrap();

    let (succeeded, stderr) = Server::start(&db, "shared-vault", &[]).close();
    assert!(!succeeded);
    assert!(stderr.contains("locked by another process"), "{stderr}");
    drop(held);
}
