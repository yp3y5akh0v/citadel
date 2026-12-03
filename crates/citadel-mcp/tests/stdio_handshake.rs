//! End-to-end integration test: spawn the real `citadeldb-mcp` binary and drive a
//! JSON-RPC session over stdio. Exercises the live `serve_stdio` IO loop, the CLI,
//! and the encrypted-by-default region with the mock embedder (so it runs in CI).

use std::process::Command;

use serde_json::Value;

mod session;

/// Exchange `requests` with a server on the mock embedder, so the test never hits the network.
fn run_session(requests: &str) -> Vec<Value> {
    session::run(
        &["--embedder", "mock", "--allow-protected-memory-erasure"],
        requests,
    )
}

/// A file of the repository around this crate; `None` in the published crate, which omits it.
fn repository_file(path: &str) -> Option<String> {
    let crate_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    // `cargo package` writes `Cargo.toml.orig`, so only the published crate has one.
    if crate_dir.join("Cargo.toml.orig").exists() {
        return None;
    }
    let path = crate_dir.join("../..").join(path);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    Some(text)
}

#[test]
fn serving_without_an_embedder_is_refused_before_the_database_is_opened() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("missing-embedder.cdl");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args(["--db", db.to_str().unwrap()])
        .env("CITADEL_KEY", "integration-test")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("--embedder <name> is required"), "{stderr}");
    assert!(
        !db.exists(),
        "invalid configuration must not create a database"
    );
}

#[test]
fn serving_with_an_empty_passphrase_is_refused_before_the_database_is_opened() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("empty-passphrase.cdl");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args(["--db", db.to_str().unwrap(), "--embedder", "mock"])
        .env("CITADEL_KEY", "")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("must not be empty"), "{stderr}");
    assert!(!db.exists(), "an empty key must not create a database");
}

#[test]
fn an_invalid_embedder_is_refused_before_the_database_is_opened() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("invalid-embedder.cdl");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--embedder",
            "not-a-real-embedder",
        ])
        .env("CITADEL_KEY", "integration-test")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("not-a-real-embedder"), "{stderr}");
    assert!(
        !db.exists(),
        "an invalid embedder must not leave a database behind"
    );
}

#[cfg(feature = "kodama-embed")]
#[test]
fn a_missing_local_model_does_not_leave_a_new_vault_behind() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("missing-model.cdl");
    let model = dir.path().join("model-does-not-exist");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--embedder",
            "e5-large",
            "--model-dir",
            model.to_str().unwrap(),
        ])
        .env("CITADEL_KEY", "integration-test")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("load embedder"), "{stderr}");
    assert!(!db.exists(), "a model failure must not create a database");
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "a model failure must not leave key or database sidecars"
    );
}

#[cfg(feature = "kodama-embed")]
#[test]
fn a_missing_local_reranker_does_not_leave_a_new_vault_behind() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("missing-reranker.cdl");
    let reranker = dir.path().join("reranker-does-not-exist");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--embedder",
            "mock",
            "--reranker",
            "ms-marco-minilm",
            "--reranker-dir",
            reranker.to_str().unwrap(),
        ])
        .env("CITADEL_KEY", "integration-test")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("load reranker"), "{stderr}");
    assert!(
        !db.exists(),
        "a reranker failure must not create a database"
    );
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "a reranker failure must not leave key or database sidecars"
    );
}

#[test]
fn mock_reuses_an_existing_regions_persisted_vector_shape() {
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("mock-dimension.cdl");
    let database = citadel::DatabaseBuilder::new(&db)
        .passphrase(b"integration-test")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create()
        .unwrap();
    let memory = citadel_mem::MemoryEngine::open(Arc::new(database)).unwrap();
    memory
        .create_region(
            "custom",
            Arc::new(citadel_mem::MockEmbedder::with_metric(
                64,
                citadel_mem::EmbeddingMetric::L2,
            )),
        )
        .unwrap();
    drop(memory);

    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--region",
            "custom",
            "--region-mode",
            "plaintext",
            "--embedder",
            "mock",
        ])
        .env("CITADEL_KEY", "integration-test")
        .output()
        .expect("run citadeldb-mcp");

    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("mock embedder (dim=64, metric=L2)"),
        "{stderr}"
    );
}

#[test]
fn registry_manifest_requires_the_cli_embedder_argument() {
    let Some(source) = repository_file("server.json") else {
        return;
    };
    let manifest: Value = serde_json::from_str(&source).unwrap();
    let arguments = manifest["packages"][0]["packageArguments"]
        .as_array()
        .unwrap();
    let embedder = arguments
        .iter()
        .find(|argument| argument["name"] == "--embedder")
        .expect("server registry manifest declares --embedder");
    assert_eq!(embedder["isRequired"], true);
}

/// The model cache is empty, so the launch stops at the embedder once every argument is accepted.
#[cfg(feature = "hub")]
#[test]
fn plugin_launch_arguments_are_accepted_up_to_model_loading() {
    let Some(source) = repository_file("plugin/.mcp.json") else {
        return;
    };
    let manifest: Value = serde_json::from_str(&source).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("memory");
    std::fs::create_dir(&folder).unwrap();
    let arguments: Vec<String> = manifest["mcpServers"]["memory"]["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|argument| argument.as_str().unwrap())
        .skip_while(|argument| *argument != "citadeldb-mcp")
        .skip(1)
        .map(|argument| argument.replace("${user_config.folder}", folder.to_str().unwrap()))
        .collect();

    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args(&arguments)
        .env("CITADEL_KEY", "integration-test")
        .env("CITADEL_MODELS_DIR", dir.path().join("models"))
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("embedder 'e5-large' is not downloaded"),
        "{stderr}"
    );
    assert_eq!(
        std::fs::read_dir(&folder).unwrap().count(),
        0,
        "a missing model must not create a database"
    );
}

#[test]
fn plugin_skill_names_only_tools_the_server_serves() {
    let Some(skill) = repository_file("plugin/skills/encrypted-memory/SKILL.md") else {
        return;
    };
    let responses = run_session(concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"stdio-test","version":"1.0.0"},"io.modelcontextprotocol/clientCapabilities":{}}}}"#,
        "\n",
    ));
    let served: Vec<&str> = responses[0]["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();

    let named: Vec<&str> = skill
        .split(|character: char| !character.is_ascii_lowercase() && character != '_')
        .filter(|word| word.len() > "mem_".len() && word.starts_with("mem_"))
        .collect();
    assert!(!named.is_empty(), "the skill names no tool");
    for tool in named {
        assert!(
            served.contains(&tool),
            "the skill names `{tool}`, which the server does not serve"
        );
    }
}

#[test]
fn plugin_manifest_carries_the_release_version() {
    let Some(source) = repository_file("plugin/.claude-plugin/plugin.json") else {
        return;
    };
    let manifest: Value = serde_json::from_str(&source).unwrap();
    assert_eq!(manifest["version"], env!("CARGO_PKG_VERSION"));
}

/// Run `managed` in the home folder `home`, which holds no models, with the plugin options given.
#[cfg(feature = "hub")]
fn run_managed(
    home: &std::path::Path,
    folder: Option<&std::path::Path>,
    passphrase: Option<&str>,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"));
    command
        .arg("managed")
        .env("USERPROFILE", home)
        .env("HOME", home)
        .env_remove("CITADEL_MODELS_DIR")
        .env_remove("CLAUDE_PLUGIN_OPTION_FOLDER")
        .env_remove("CLAUDE_PLUGIN_OPTION_PASSPHRASE");
    if let Some(folder) = folder {
        command.env("CLAUDE_PLUGIN_OPTION_FOLDER", folder);
    }
    if let Some(passphrase) = passphrase {
        command.env("CLAUDE_PLUGIN_OPTION_PASSPHRASE", passphrase);
    }
    command.output().expect("run citadeldb-mcp")
}

/// The model cache is empty, so a launch that reaches the embedder has opened the vault.
#[cfg(feature = "hub")]
#[test]
fn managed_opens_the_vault_in_the_plugin_folder_with_the_plugin_passphrase() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("memory");
    std::fs::create_dir(&folder).unwrap();
    let vault = citadel::DatabaseBuilder::new(folder.join("memory.cdl"))
        .passphrase(b"right-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .enable_region_keys(true)
        .create()
        .unwrap();
    drop(vault);

    let refused = run_managed(dir.path(), Some(&folder), Some("wrong-passphrase"));
    assert!(!refused.status.success());
    let stderr = String::from_utf8(refused.stderr).unwrap();
    assert!(stderr.contains("open database"), "{stderr}");

    let opened = run_managed(dir.path(), Some(&folder), Some("right-passphrase"));
    assert!(!opened.status.success());
    let stderr = String::from_utf8(opened.stderr).unwrap();
    assert!(
        stderr.contains("embedder 'e5-large' is not downloaded"),
        "{stderr}"
    );
    assert!(!stderr.contains("open database"), "{stderr}");
}

/// The one vault is in `.citadel/memory` of the home folder, so a refused passphrase proves
/// that this is the vault a start without a folder opens.
#[cfg(feature = "hub")]
#[test]
fn managed_keeps_the_memory_in_the_home_folder_when_the_plugin_names_no_folder() {
    let home = tempfile::tempdir().unwrap();

    let fresh = run_managed(home.path(), None, Some("right-passphrase"));
    assert!(!fresh.status.success());
    let stderr = String::from_utf8(fresh.stderr).unwrap();
    assert!(
        stderr.contains("embedder 'e5-large' is not downloaded"),
        "{stderr}"
    );
    assert_eq!(
        std::fs::read_dir(home.path()).unwrap().count(),
        0,
        "a start without models must create nothing"
    );

    let folder = home.path().join(".citadel").join("memory");
    std::fs::create_dir_all(&folder).unwrap();
    let vault = citadel::DatabaseBuilder::new(folder.join("memory.cdl"))
        .passphrase(b"right-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .enable_region_keys(true)
        .create()
        .unwrap();
    drop(vault);
    for unnamed in [None, Some(std::path::Path::new(" "))] {
        let refused = run_managed(home.path(), unnamed, Some("wrong-passphrase"));
        assert!(!refused.status.success());
        let stderr = String::from_utf8(refused.stderr).unwrap();
        assert!(stderr.contains("open database"), "{stderr}");
    }
}

#[cfg(feature = "hub")]
#[test]
fn managed_names_the_folder_option_when_no_home_folder_is_known() {
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .arg("managed")
        .env_remove("USERPROFILE")
        .env_remove("HOME")
        .env_remove("CLAUDE_PLUGIN_OPTION_FOLDER")
        .env("CLAUDE_PLUGIN_OPTION_PASSPHRASE", "passphrase")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("CLAUDE_PLUGIN_OPTION_FOLDER"), "{stderr}");
}

#[cfg(feature = "hub")]
#[test]
fn managed_needs_the_plugin_passphrase() {
    let home = tempfile::tempdir().unwrap();
    let memory = home.path().join("memory");
    for (folder, passphrase) in [
        (None, None),
        (Some(memory.as_path()), None),
        (Some(memory.as_path()), Some("")),
    ] {
        let out = run_managed(home.path(), folder, passphrase);
        assert!(!out.status.success());
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stderr.contains("CLAUDE_PLUGIN_OPTION_PASSPHRASE"),
            "{stderr}"
        );
    }
    assert_eq!(
        std::fs::read_dir(home.path()).unwrap().count(),
        0,
        "a refused start must create nothing"
    );
}

#[cfg(feature = "hub")]
#[test]
fn managed_takes_no_arguments() {
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args(["managed", "--db", "elsewhere.cdl"])
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("unknown managed argument: --db"),
        "{stderr}"
    );
}

#[cfg(not(feature = "hub"))]
#[test]
fn managed_needs_a_build_that_downloads_models() {
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .arg("managed")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("`managed` needs a build with --features hub"),
        "{stderr}"
    );
}

#[cfg(feature = "kodama-embed")]
#[test]
fn an_existing_vault_is_authenticated_before_models_are_loaded() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("existing.cdl");
    let opened = citadel::DatabaseBuilder::new(&db)
        .passphrase(b"right-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create()
        .unwrap();
    drop(opened);

    let missing_model = dir.path().join("model-does-not-exist");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--embedder",
            "e5-large",
            "--model-dir",
            missing_model.to_str().unwrap(),
        ])
        .env("CITADEL_KEY", "wrong-passphrase")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("open database"), "{stderr}");
    assert!(!stderr.contains("load embedder"), "{stderr}");
}

#[cfg(feature = "kodama-embed")]
#[test]
fn an_unknown_model_is_rejected_before_an_existing_vault_is_opened() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("existing-invalid-model.cdl");
    let opened = citadel::DatabaseBuilder::new(&db)
        .passphrase(b"right-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create()
        .unwrap();
    drop(opened);

    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--embedder",
            "not-a-real-embedder",
        ])
        .env("CITADEL_KEY", "wrong-passphrase")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("unknown embedder"), "{stderr}");
    assert!(!stderr.contains("open database"), "{stderr}");
}

#[test]
fn stdio_round_trip_remember_recall_forget() {
    let requests = concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"stdio-test","version":"1.0.0"}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        "\n",
        r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":999,"reason":"no such request"}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mem_remember","arguments":{"text":"the sky is blue today"}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mem_recall","arguments":{"query":"sky","k":5}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"mem_evict","arguments":{"policy":"purge_region","confirm_region":"demo"}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"mem_recall","arguments":{"query":"sky","k":5}}}"#,
        "\n",
    );
    let resps = run_session(requests);

    // 6 requests carry an id; the notification gets no reply.
    assert_eq!(resps.len(), 6);
    assert_eq!(resps[0]["result"]["serverInfo"]["name"], "citadel-mem");
    assert_eq!(resps[1]["result"]["tools"].as_array().unwrap().len(), 15);
    assert_eq!(resps[2]["result"]["isError"], false);
    assert!(resps[3]["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("the sky is blue today"));
    assert_eq!(resps[4]["result"]["isError"], false);
    // After purge_region the region is forgotten: recall returns no hits.
    assert!(resps[5]["result"]["structuredContent"]["hits"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn stdio_supports_stateless_discovery_and_deterministic_tools() {
    let requests = concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"stdio-test","version":"1.0.0"},"io.modelcontextprotocol/clientCapabilities":{}}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"stdio-test","version":"1.0.0"},"io.modelcontextprotocol/clientCapabilities":{}}}}"#,
        "\n",
    );
    let responses = run_session(requests);
    assert_eq!(responses.len(), 2);

    let discover = &responses
        .iter()
        .find(|response| response["id"] == 1)
        .unwrap()["result"];
    assert_eq!(
        discover["supportedVersions"],
        serde_json::json!(["2026-07-28", "2025-11-25", "2025-06-18"])
    );
    assert_eq!(discover["resultType"], "complete");
    assert_eq!(discover["ttlMs"], 3_600_000);
    assert_eq!(discover["cacheScope"], "public");

    let tools_response = responses
        .iter()
        .find(|response| response["id"] == 2)
        .unwrap();
    let tools = tools_response["result"]["tools"].as_array().unwrap();
    let names: Vec<_> = tools.iter().map(|tool| &tool["name"]).collect();
    assert_eq!(
        names,
        [
            "mem_recall",
            "mem_fetch",
            "mem_get",
            "mem_edges",
            "mem_profile",
            "mem_summarize",
            "mem_verify",
            "mem_remember",
            "mem_remember_batch",
            "mem_update",
            "mem_link",
            "mem_unlink",
            "mem_evolve",
            "mem_evict",
            "mem_forget",
        ]
    );
    assert_eq!(tools_response["result"]["resultType"], "complete");
    assert_eq!(tools_response["result"]["cacheScope"], "public");
}

#[test]
fn both_handshakes_carry_the_same_instructions() {
    let initialized = run_session(concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"stdio-test","version":"1.0.0"}}}"#,
        "\n",
    ));
    let discovered = run_session(concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"stdio-test","version":"1.0.0"},"io.modelcontextprotocol/clientCapabilities":{}}}}"#,
        "\n",
    ));

    let instructions = initialized[0]["result"]["instructions"]
        .as_str()
        .expect("initialize carries instructions");
    assert!(instructions.contains("mem_recall"), "{instructions}");
    assert_eq!(discovered[0]["result"]["instructions"], instructions);
}

#[test]
fn a_new_vault_gets_the_folder_its_path_names() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("not").join("there").join("memory.cdl");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args(["--db", db.to_str().unwrap(), "--embedder", "mock"])
        .env("CITADEL_KEY", "integration-test")
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run citadeldb-mcp");

    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(db.exists());
}

#[cfg(feature = "kodama-embed")]
#[test]
fn a_missing_local_model_does_not_leave_a_new_folder_behind() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("not").join("there").join("memory.cdl");
    let model = dir.path().join("model-does-not-exist");
    let out = Command::new(env!("CARGO_BIN_EXE_citadeldb-mcp"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--embedder",
            "e5-large",
            "--model-dir",
            model.to_str().unwrap(),
        ])
        .env("CITADEL_KEY", "integration-test")
        .output()
        .expect("run citadeldb-mcp");

    assert!(!out.status.success());
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "a model failure must not create the vault's folder"
    );
}
