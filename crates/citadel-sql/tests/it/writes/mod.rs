//! INSERT, UPDATE and DELETE, upserts, and what they return.

mod compiled_insert_scope;
mod compiled_temp_insert;
mod conditional_update_refresh;
mod correlated_mutations;
mod correlated_set_guard;
mod delete_fast;
mod delete_returning_truncate;
mod dml_target_aliases;
mod insert_select;
mod insert_select_torture;
mod overflow_rows;
mod returning;
mod returning_torture;
mod row_changes;
mod temp_update_routing;
mod update_plain_values;
mod upsert;
mod upsert_mutation_semantics;
mod write_scans;
