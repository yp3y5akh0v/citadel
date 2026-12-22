//! Tables and their columns: how they are made, changed, emptied and stored in the catalog.

mod alter_table;
mod catalog_snapshot;
mod generated_columns;
mod generated_columns_torture;
mod lazy_default_coercion;
mod reindex;
mod row_count_boundary;
mod schema_codec;
mod strict;
mod strict_insert_paths;
mod system_tables;
mod truncate;
mod truncate_torture;
