//! The integration tests, built as one binary: each file directly under `tests/` links
//! its own copy of the crate and its dependencies.

mod semantic_recall;
mod session;
mod shared_vault;
mod stdio_handshake;
