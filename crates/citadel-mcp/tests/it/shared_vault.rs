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

#[test]
fn an_endpoint_asks_the_work_its_vault_asks() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let desktop = citadel::Argon2Profile::Desktop;
    drop(
        citadel::DatabaseBuilder::new(&db)
            .passphrase(b"shared-vault")
            .argon2_profile(desktop)
            .enable_region_keys(true)
            .create()
            .unwrap(),
    );

    let mut holder = Server::initialized(&db);
    let endpoint = std::fs::read(dir.path().join("memory.cdl.citadel-serve")).unwrap();
    let asked: Vec<u32> = endpoint[3..15]
        .chunks(4)
        .map(|cost| u32::from_le_bytes(cost.try_into().unwrap()))
        .collect();
    assert_eq!(endpoint[2], citadel::KdfAlgorithm::Argon2id as u8);
    assert_eq!(
        asked,
        [desktop.m_cost(), desktop.t_cost(), desktop.p_cost()],
        "guessing against the endpoint must cost what guessing against the key file costs"
    );

    let mut joined = Server::initialized(&db);
    joined.call("mem_remember", json!({"text": "the release tag is v7"}));
    assert_eq!(holder.recalled("release tag"), ["the release tag is v7"]);
    let (succeeded, stderr) = joined.close();
    assert!(succeeded, "{stderr}");
    let (succeeded, stderr) = holder.close();
    assert!(succeeded, "{stderr}");
}

#[test]
fn an_endpoint_the_passphrase_did_not_seal_is_never_contacted() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let held = citadel::DatabaseBuilder::new(&db)
        .passphrase(b"shared-vault")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create()
        .unwrap();
    let planted = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    planted.set_nonblocking(true).unwrap();
    let port = planted.local_addr().unwrap().port();
    // A port and the vault's key derivation, then a salt and a seal that no holder of the
    // passphrase made.
    let iot = citadel::Argon2Profile::Iot;
    let mut endpoint = port.to_le_bytes().to_vec();
    endpoint.push(citadel::KdfAlgorithm::Argon2id as u8);
    for cost in [iot.m_cost(), iot.t_cost(), iot.p_cost()] {
        endpoint.extend(cost.to_le_bytes());
    }
    endpoint.extend([0x5a; 48]);
    std::fs::write(dir.path().join("memory.cdl.citadel-serve"), endpoint).unwrap();

    let mut server = Server::start(&db, "shared-vault", &[]);
    let contacted = loop {
        let exited = server.child.try_wait().unwrap().is_some();
        match planted.accept() {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            _ => break true,
        }
        if exited {
            break false;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    if contacted {
        server.kill();
        panic!("the process showed its key to an endpoint that anyone could have written");
    }
    let (succeeded, stderr) = server.close();
    assert!(!succeeded);
    assert!(
        stderr.contains("do not hold the same passphrase"),
        "{stderr}"
    );
    drop(held);
}

#[test]
fn connections_that_prove_nothing_do_not_keep_a_real_process_out() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.cdl");
    let mut holder = Server::initialized(&db);
    let endpoint = std::fs::read(dir.path().join("memory.cdl.citadel-serve")).unwrap();
    let port = u16::from_le_bytes([endpoint[0], endpoint[1]]);

    let silent: Vec<_> = (0..40)
        .filter_map(|_| std::net::TcpStream::connect(("127.0.0.1", port)).ok())
        .collect();
    assert!(!silent.is_empty());

    let mut joined = Server::initialized(&db);
    joined.call("mem_remember", json!({"text": "the cache key is build-7"}));
    assert_eq!(holder.recalled("cache key"), ["the cache key is build-7"]);

    drop(silent);
    let (succeeded, stderr) = joined.close();
    assert!(succeeded, "{stderr}");
    let (succeeded, stderr) = holder.close();
    assert!(succeeded, "{stderr}");
}
