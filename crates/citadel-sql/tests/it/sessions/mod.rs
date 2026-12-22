//! What a connection keeps between statements: transactions, savepoints, prepared statements,
//! parameters, caches, the clock and temporary tables.

mod cancellation;
mod concurrency_torture;
mod cross_connection_visibility;
mod live_queries;
mod parameter_scope;
mod parameters;
mod prepared;
mod prepared_read_context;
mod prepared_torture;
mod read_context_cache;
mod result_cache;
mod savepoint_torture;
mod savepoints;
mod script_execution;
mod script_torture;
mod session_timezone_clock;
mod temp_tables_survive_schema_reload;
mod transactions;
mod txn_torture;
