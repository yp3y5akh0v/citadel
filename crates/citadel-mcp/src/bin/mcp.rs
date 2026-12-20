//! Model Context Protocol (MCP) server for persistent AI memory in a local Citadel vault.
//!
//! An MCP client starts this binary and exchanges JSON-RPC messages over stdio.
//! Diagnostics go to stderr. The default region mode seals each record with its
//! own key. `--region-mode plaintext` disables per-record sealing and cryptographic
//! erasure while retaining database encryption.
//!
//! In manual mode, set the vault passphrase in `CITADEL_KEY` and choose an
//! embedder. Use `--embedder mock` for keyword-only recall. For semantic recall,
//! download the models before starting the server or provide local checkpoints.
//!
//! ```text
//! citadeldb-mcp pull e5-large              # download to ~/.citadel/models
//! citadeldb-mcp pull ms-marco-minilm       # cross-encoder reranker
//! citadeldb-mcp --db memory.cdl --embedder e5-large --reranker ms-marco-minilm
//! ```
//!
//! Use `--model-dir` and `--reranker-dir` for local checkpoints. Models run on
//! the CPU by default. `--device auto` tries CUDA, discrete Vulkan and CPU in
//! order. `--precision quantized` selects the INT8 preset for `e5-large`.
//!
//! In managed mode, `citadeldb-mcp managed` reads the folder and passphrase
//! from the plugin options and downloads missing `e5-large` and `ms-marco-minilm`
//! files automatically.
//!
//! Claude Desktop config (claude_desktop_config.json):
//! ```json
//! { "mcpServers": { "citadel": {
//!     "command": "citadeldb-mcp",
//!     "args": ["--db", "/path/memory.cdl", "--region", "default",
//!              "--embedder", "e5-large", "--reranker", "ms-marco-minilm"],
//!     "env": { "CITADEL_KEY": "<passphrase>" } } } }
//! ```

use std::process::ExitCode;

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    match citadel_mcp::run(&argv) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("citadeldb-mcp: {e}");
            ExitCode::FAILURE
        }
    }
}
