//! The integration tests, built as one binary: each file directly under `tests/` links
//! its own copy of the crate and its dependencies. `statement_fuzz` stays separate
//! because it replaces the process-wide panic hook.

mod access_paths;
mod aggregation;
mod answers;
mod basics;
mod cell;
mod collation;
mod definitions;
mod differential;
mod draw;
mod integrity;
mod join_queries;
mod json_suite;
mod nested_queries;
mod queries;
mod search;
mod sessions;
mod stored_programs;
mod values;
mod window_queries;
mod writes;
