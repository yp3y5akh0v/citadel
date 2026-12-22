//! The integration tests, built as one binary: each file directly under `tests/` links
//! its own copy of the crate and its dependencies.

mod db_reuse;
mod env_guard;
mod harness;
mod interrupted_run;
mod launch_preflight;
mod longmemeval;
mod request_parity;
