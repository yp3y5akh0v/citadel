//! Constraints, references between tables, and indexes that agree with their rows.

mod constraint_torture;
mod constraints;
mod deferrable_fk;
mod fk_actions;
mod fk_cascade;
mod fk_index;
mod index_maintenance;
mod insert_references;
mod mutation_identity;
mod mutation_key_identity;
mod raw_composite_errors;
mod statement_keys;
