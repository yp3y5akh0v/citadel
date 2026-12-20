//! Model Context Protocol (MCP) server for persistent AI memory in a local Citadel vault.
//! The server exposes one [`citadel_mem`] region through tools over JSON-RPC 2.0 on stdio.

mod channel;
mod holder;
#[cfg(feature = "kodama-embed")]
mod model_cache;
#[cfg(feature = "hub")]
mod preparing;
pub mod protocol;
mod relay;
pub mod serve;
pub mod server;
mod types;

pub use serve::{run, serve_with_config, ServeConfig};
pub use server::serve_stdio;

#[cfg(feature = "hub")]
pub use serve::pull_model;
