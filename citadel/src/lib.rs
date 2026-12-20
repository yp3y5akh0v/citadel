//! Embedded database at the core of Citadel's local-first data ecosystem.
//!
//! Use [`DatabaseBuilder`] to create or open an encrypted [`Database`].
//! This crate provides key-value transactions and peer synchronization.
//! Add [`citadeldb-sql`](https://crates.io/crates/citadeldb-sql) for SQL and vector
//! queries or [`citadeldb-mem`](https://crates.io/crates/citadeldb-mem) for AI memory.

mod atom_store;
mod builder;
mod database;
mod inspect;
mod key_codec;
mod region_store;

#[cfg(feature = "audit-log")]
pub mod audit;

// Public API
pub use builder::DatabaseBuilder;
pub use citadel_sync::SyncKey;
pub use database::{
    Database, DbStats, KeyLifecycleGuard, KeyStoreFacts, MemoryAtomCallbackGuard,
    MemoryAtomInvalidator, MemoryEdgesGuard, MemoryRegionGuard, MemoryRegionInvalidator,
    SharedCache, SlotCounts, SqlCacheHandle, SyncOutcome, UpgradeReport,
};
pub use inspect::{
    default_key_path, inspect_vault, inspect_vault_with_key, KeyFileInfo, KeyFileStatus, VaultInfo,
};
pub use key_codec::{SlotRecord, SlotState};

#[cfg(feature = "audit-log")]
pub use audit::{
    read_audit_log, scan_corrupted_audit_log, verify_audit_log, AuditConfig, AuditDetail,
    AuditEntry, AuditEventType, AuditVerifyResult, ScanResult,
};
pub use citadel_core::error::{Error, Result};
pub use citadel_core::types::{Argon2Profile, CipherId, KdfAlgorithm, SyncMode};
pub use citadel_core::CancelToken;
pub use citadel_txn::integrity::{IntegrityError, IntegrityReport};
pub use citadel_txn::manager::ScanMeasurement;

// Internal crate re-exports (used by integration tests and advanced usage)
pub use citadel_buffer as buffer;
pub use citadel_core as core;
pub use citadel_crypto as crypto;
pub use citadel_io as io;
pub use citadel_page as page;
pub use citadel_txn as txn;
