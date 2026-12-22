//! Real-model semantic-recall integration test (local-only; not run in CI).
//!
//! Requires a local bge-large model:
//!   set CITADEL_BGE_LARGE_DIR to a bge-large-en-v1.5 directory, then
//!   cargo test -p citadeldb-mcp -- --ignored
//! `CITADEL_TEST_DEVICE` picks the device (`cuda`, `vulkan`, `auto`); unset, the processor.
//!
//! The query is a paraphrase with near-zero word overlap with its target atom, so
//! only a real semantic embedder ranks the right atom first - the mock keyword
//! embedder cannot.

use crate::session;

#[test]
#[ignore = "needs CITADEL_BGE_LARGE_DIR -> a local bge-large-en-v1.5 directory"]
fn bge_large_semantic_recall() {
    let model_dir = std::env::var("CITADEL_BGE_LARGE_DIR")
        .expect("set CITADEL_BGE_LARGE_DIR to a local bge-large-en-v1.5 directory");
    let device = std::env::var("CITADEL_TEST_DEVICE").unwrap_or_else(|_| "cpu".into());

    let requests = concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"semantic-recall-test","version":"1.0.0"}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mem_remember","arguments":{"text":"Citadel seals every page with AES-256 and verifies integrity using HMAC."}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mem_remember","arguments":{"text":"Plants turn sunlight, water, and carbon dioxide into sugar and oxygen."}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mem_recall","arguments":{"query":"How is the data kept confidential and protected from tampering?","k":2}}}"#,
        "\n",
    );

    let responses = session::run(
        &[
            "--embedder",
            "bge-large",
            "--model-dir",
            &model_dir,
            "--device",
            &device,
        ],
        requests,
    );

    // The final response is the paraphrase recall; the top hit must be the
    // security atom, which only semantic (not keyword) recall can surface.
    let recall = responses.last().unwrap();
    let top = &recall["result"]["structuredContent"]["hits"][0]["text"];
    assert!(
        top.as_str().is_some_and(|text| text.contains("AES-256")),
        "semantic recall should rank the security atom first; got: {recall}"
    );
}
