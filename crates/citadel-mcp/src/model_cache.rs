#[cfg(feature = "hub")]
use citadel_mem::ModelFile;
#[cfg(feature = "hub")]
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "hub", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "hub", serde(rename_all = "snake_case"))]
pub(super) enum ModelKind {
    Embedder,
    Reranker,
}

impl ModelKind {
    #[cfg(feature = "hub")]
    fn label(self) -> &'static str {
        match self {
            Self::Embedder => "embedder",
            Self::Reranker => "reranker",
        }
    }

    #[cfg(feature = "hub")]
    fn directory_flag(self) -> &'static str {
        match self {
            Self::Embedder => "--model-dir",
            Self::Reranker => "--reranker-dir",
        }
    }
}

#[derive(Debug)]
#[cfg_attr(not(feature = "hub"), allow(dead_code))]
struct ArtifactSpec {
    name: &'static str,
    size: u64,
    sha256: &'static str,
}

#[derive(Debug)]
#[cfg_attr(not(feature = "hub"), allow(dead_code))]
pub(super) struct SnapshotSpec {
    pub(super) name: &'static str,
    pub(super) kind: ModelKind,
    pub(super) repo: &'static str,
    pub(super) revision: &'static str,
    files: [ArtifactSpec; 3],
}

#[derive(Debug)]
#[cfg(feature = "hub")]
pub(super) struct ModelArtifacts {
    pub(super) config: ModelFile<'static>,
    pub(super) tokenizer: ModelFile<'static>,
    pub(super) weights: ModelFile<'static>,
    pub(super) dir: PathBuf,
}

const SNAPSHOTS: [SnapshotSpec; 7] = [
    SnapshotSpec {
        name: "e5-large",
        kind: ModelKind::Embedder,
        repo: "intfloat/e5-large",
        revision: "4dc6d853a804b9c8886ede6dda8a073b7dc08a81",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 611,
                sha256: "d960925459889922fd6b3078e05d89c5b0fadd0018d26421699066cdd98bfb3a",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 466_081,
                sha256: "5fd1c882abbd30517dced455a2c9768945ec726b96727927e4959348d9de550b",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 1_340_616_616,
                sha256: "93e04bd3ec4911982905395e3c48ee739ddb8aa88380b8ce27f1fd20bfa5fa8e",
            },
        ],
    },
    SnapshotSpec {
        name: "e5-large-v2",
        kind: ModelKind::Embedder,
        repo: "intfloat/e5-large-v2",
        revision: "f169b11e22de13617baa190a028a32f3493550b6",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 616,
                sha256: "2394ce5c9ffac96c88496de5d7a92f5d3fec1015b9d25f9f85545f13dfd7a269",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 711_396,
                sha256: "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 1_340_616_616,
                sha256: "d741c1a688a6169af0ecb5a047c44645cd992c31e1bf431269f98bba9ae2911a",
            },
        ],
    },
    SnapshotSpec {
        name: "bge-small",
        kind: ModelKind::Embedder,
        repo: "BAAI/bge-small-en-v1.5",
        revision: "5c38ec7c405ec4b44b94cc5a9bb96e735b38267a",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 743,
                sha256: "094f8e891b932f2000c92cfc663bac4c62069f5d8af5b5278c4306aef3084750",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 711_396,
                sha256: "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 133_466_304,
                sha256: "3c9f31665447c8911517620762200d2245a2518d6e7208acc78cd9db317e21ad",
            },
        ],
    },
    SnapshotSpec {
        name: "bge-base",
        kind: ModelKind::Embedder,
        repo: "BAAI/bge-base-en-v1.5",
        revision: "a5beb1e3e68b9ab74eb54cfd186867f64f240e1a",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 777,
                sha256: "bc00af31a4a31b74040d73370aa83b62da34c90b75eb77bfa7db039d90abd591",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 711_396,
                sha256: "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 437_955_512,
                sha256: "c7c1988aae201f80cf91a5dbbd5866409503b89dcaba877ca6dba7dd0a5167d7",
            },
        ],
    },
    SnapshotSpec {
        name: "bge-large",
        kind: ModelKind::Embedder,
        repo: "BAAI/bge-large-en-v1.5",
        revision: "d4aa6901d3a41ba39fb536a557fa166f842b0e09",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 779,
                sha256: "446712fac367857b4b1302762fe1cd7bfa8b3c4b77b4dc5d77c4025407660896",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 711_396,
                sha256: "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 1_340_616_616,
                sha256: "45e1954914e29bd74080e6c1510165274ff5279421c89f76c418878732f64ae7",
            },
        ],
    },
    SnapshotSpec {
        name: "minilm",
        kind: ModelKind::Embedder,
        repo: "sentence-transformers/all-MiniLM-L6-v2",
        revision: "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 612,
                sha256: "953f9c0d463486b10a6871cc2fd59f223b2c70184f49815e7efbcab5d8908b41",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 466_247,
                sha256: "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 90_868_376,
                sha256: "53aa51172d142c89d9012cce15ae4d6cc0ca6895895114379cacb4fab128d9db",
            },
        ],
    },
    SnapshotSpec {
        name: "ms-marco-minilm",
        kind: ModelKind::Reranker,
        repo: "cross-encoder/ms-marco-MiniLM-L-6-v2",
        revision: "233902d25c440f23af6f7d6e94d2946bac0bee0a",
        files: [
            ArtifactSpec {
                name: "config.json",
                size: 794,
                sha256: "380e02c93f431831be65d99a4e7e5f67c133985bf2e77d9d4eba46847190bacc",
            },
            ArtifactSpec {
                name: "tokenizer.json",
                size: 711_396,
                sha256: "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            },
            ArtifactSpec {
                name: "model.safetensors",
                size: 90_870_598,
                sha256: "821d1aa69520101d6e0737f78a042ae25b19e5cb9160701909d10434f4aeb0ae",
            },
        ],
    },
];

pub(super) fn embedder_snapshot(name: &str) -> Option<&'static SnapshotSpec> {
    SNAPSHOTS
        .iter()
        .find(|spec| spec.kind == ModelKind::Embedder && spec.name == name)
}

pub(super) fn reranker_snapshot(name: &str) -> Option<&'static SnapshotSpec> {
    SNAPSHOTS
        .iter()
        .find(|spec| spec.kind == ModelKind::Reranker && spec.name == name)
}

#[cfg(feature = "hub")]
mod hub {
    use super::{ArtifactSpec, ModelArtifacts, SnapshotSpec};
    use citadel_mem::ModelFile;
    use serde::{Deserialize, Serialize};
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    use std::fs::{self, File, OpenOptions, TryLockError};
    use std::io::{BufReader, Read, Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::time::{Duration, SystemTime};

    const MANIFEST_VERSION: u32 = 1;
    const MANIFEST_FILE: &str = "citadel-model.json";
    const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
    const COPY_BUFFER_BYTES: usize = 64 * 1024;
    /// A connection that delivers nothing for this long has failed.
    const STALL_LIMIT: Duration = Duration::from_secs(60);
    /// A per-process staging folder that nothing wrote to for this long has no owner.
    const ABANDONED_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SnapshotManifest {
        version: u32,
        name: String,
        kind: super::ModelKind,
        repo: String,
        revision: String,
        files: Vec<ManifestArtifact>,
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ManifestArtifact {
        name: String,
        size: u64,
        sha256: String,
        blake3: String,
    }

    struct FetchResponse {
        reader: Box<dyn Read>,
        /// Where in the file the reader starts: the position asked for, or 0 for the whole file.
        offset: u64,
    }

    /// Why a pull ended without a snapshot.
    #[derive(Debug)]
    pub(crate) enum PullError {
        /// The host sent bytes that are not the pinned file. They were dropped.
        WrongContent(String),
        Failed(String),
    }

    impl std::fmt::Display for PullError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let (Self::WrongContent(reason) | Self::Failed(reason)) = self;
            formatter.write_str(reason)
        }
    }

    impl From<String> for PullError {
        fn from(reason: String) -> Self {
            Self::Failed(reason)
        }
    }

    /// One artifact in the staging folder, with the digests of the bytes it holds so far.
    struct Partial<'a> {
        file: File,
        path: &'a Path,
        expected: &'a ArtifactSpec,
        size: u64,
        sha256: Sha256,
        blake3: blake3::Hasher,
    }

    impl<'a> Partial<'a> {
        /// Open the artifact with the bytes an earlier attempt saved.
        fn open(path: &'a Path, expected: &'a ArtifactSpec) -> Result<Self, String> {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)
                .map_err(|error| format!("open {}: {error}", path.display()))?;
            let mut partial = Self {
                file,
                path,
                expected,
                size: 0,
                sha256: Sha256::new(),
                blake3: blake3::Hasher::new(),
            };
            let mut buffer = [0u8; COPY_BUFFER_BYTES];
            loop {
                let read = partial
                    .file
                    .read(&mut buffer)
                    .map_err(|error| format!("read {}: {error}", path.display()))?;
                if read == 0 {
                    break;
                }
                partial.digest(&buffer[..read]);
            }
            if partial.size > expected.size {
                partial.restart()?;
            }
            Ok(partial)
        }

        fn digest(&mut self, bytes: &[u8]) {
            self.sha256.update(bytes);
            self.blake3.update(bytes);
            self.size += bytes.len() as u64;
        }

        /// Drop the saved bytes: no answer can continue them.
        fn restart(&mut self) -> Result<(), String> {
            self.file
                .set_len(0)
                .and_then(|()| self.file.seek(SeekFrom::Start(0)))
                .map_err(|error| format!("truncate {}: {error}", self.path.display()))?;
            self.size = 0;
            self.sha256 = Sha256::new();
            self.blake3 = blake3::Hasher::new();
            Ok(())
        }

        /// Append what the host sends, never past the pinned size.
        fn append(&mut self, mut reader: Box<dyn Read>, url: &str) -> Result<(), PullError> {
            let mut buffer = [0u8; COPY_BUFFER_BYTES];
            let mut last_percent = u64::MAX;
            loop {
                let read = reader.read(&mut buffer).map_err(|error| {
                    // The system's wording for a read that timed out differs by platform.
                    if error.kind() == std::io::ErrorKind::TimedOut {
                        format!("read {url}: the connection went silent")
                    } else {
                        format!("read {url}: {error}")
                    }
                })?;
                if read == 0 {
                    return Ok(());
                }
                if self.size + read as u64 > self.expected.size {
                    self.restart()?;
                    return Err(PullError::WrongContent(format!(
                        "downloaded {} is larger than the catalog size of {} bytes",
                        self.expected.name, self.expected.size
                    )));
                }
                self.file
                    .write_all(&buffer[..read])
                    .map_err(|error| format!("write {}: {error}", self.path.display()))?;
                self.digest(&buffer[..read]);
                let percent = self.size.saturating_mul(100) / self.expected.size;
                if percent != last_percent {
                    eprint!("\r  {} {percent}%", self.expected.name);
                    let _ = std::io::stderr().flush();
                    last_percent = percent;
                }
            }
        }

        /// The manifest entry of the complete artifact. Bytes that fail verification are dropped.
        fn finish(mut self) -> Result<ManifestArtifact, PullError> {
            let expected = self.expected;
            if self.size < expected.size {
                return Err(PullError::Failed(format!(
                    "download of {} stopped at {} of {} bytes",
                    expected.name, self.size, expected.size
                )));
            }
            let sha256 = hex_lower(&self.sha256.finalize_reset());
            if sha256 != expected.sha256 {
                self.restart()?;
                return Err(PullError::WrongContent(format!(
                    "downloaded {} failed SHA-256 verification: expected {}, got {sha256}",
                    expected.name, expected.sha256
                )));
            }
            self.file
                .sync_all()
                .map_err(|error| format!("sync {}: {error}", self.path.display()))?;
            eprintln!("\r  {} ({} bytes)", expected.name, self.size);
            Ok(ManifestArtifact {
                name: expected.name.to_string(),
                size: self.size,
                sha256,
                blake3: self.blake3.finalize().to_hex().to_string(),
            })
        }
    }

    pub(super) fn load_snapshot(
        models_root: &Path,
        spec: &SnapshotSpec,
    ) -> Result<ModelArtifacts, String> {
        let dir = snapshot_dir(models_root, spec);
        if !path_exists(&dir)? {
            if legacy_cache_exists(models_root, spec)? {
                return Err(format!(
                    "the cached {} '{}' at {} uses the unverifiable pre-2.1 layout; run \
                     `citadeldb-mcp pull {}` to create its pinned snapshot, or pass {} <dir> to a \
                     compatible local checkpoint",
                    spec.kind.label(),
                    spec.name,
                    models_root.join(spec.name).display(),
                    spec.name,
                    spec.kind.directory_flag()
                ));
            }
            return Err(format!(
                "{} '{}' is not downloaded at revision {}; run `citadeldb-mcp pull {}` first, or \
                 pass {} <dir> to a compatible local checkpoint",
                spec.kind.label(),
                spec.name,
                spec.revision,
                spec.name,
                spec.kind.directory_flag()
            ));
        }

        let manifest = read_validated_manifest(&dir, spec)
            .map_err(|error| invalid_snapshot_error(&dir, spec, &error))?;
        let config = read_validated_artifact(&dir, &spec.files[0], &manifest.files[0])
            .map_err(|error| invalid_snapshot_error(&dir, spec, &error))?;
        let tokenizer = read_validated_artifact(&dir, &spec.files[1], &manifest.files[1])
            .map_err(|error| invalid_snapshot_error(&dir, spec, &error))?;
        let weights = read_validated_artifact(&dir, &spec.files[2], &manifest.files[2])
            .map_err(|error| invalid_snapshot_error(&dir, spec, &error))?;
        Ok(ModelArtifacts {
            config,
            tokenizer,
            weights,
            dir,
        })
    }

    pub(super) fn pull_snapshot(
        models_root: &Path,
        spec: &SnapshotSpec,
    ) -> Result<PathBuf, PullError> {
        let agent = hub_agent(STALL_LIMIT);
        pull_snapshot_with(models_root, spec, |url, offset| {
            fetch_url(&agent, url, offset)
        })
    }

    /// Whether the snapshot's folder is in the cache; its content is verified when it is loaded.
    pub(crate) fn snapshot_present(
        models_root: &Path,
        spec: &SnapshotSpec,
    ) -> Result<bool, String> {
        path_exists(&snapshot_dir(models_root, spec))
    }

    pub(crate) fn total_bytes(spec: &SnapshotSpec) -> u64 {
        spec.files.iter().map(|file| file.size).sum()
    }

    /// The bytes of the snapshot on disk: all of them once it is finalized, else what a pull saved.
    pub(crate) fn saved_bytes(models_root: &Path, spec: &SnapshotSpec) -> u64 {
        if snapshot_dir(models_root, spec).is_dir() {
            return total_bytes(spec);
        }
        let staging = staging_dir(models_root, spec);
        spec.files
            .iter()
            .map(|file| {
                fs::metadata(staging.join(file.name)).map_or(0, |saved| saved.len().min(file.size))
            })
            .sum()
    }

    fn pull_snapshot_with<F>(
        models_root: &Path,
        spec: &SnapshotSpec,
        mut fetch: F,
    ) -> Result<PathBuf, PullError>
    where
        F: FnMut(&str, u64) -> Result<FetchResponse, String>,
    {
        let destination = snapshot_dir(models_root, spec);
        if path_exists(&destination)? {
            return Ok(verified(destination, spec)?);
        }

        let parent = models_root.join(spec.name);
        fs::create_dir_all(&parent)
            .map_err(|error| format!("create model cache {}: {error}", parent.display()))?;
        let _lock = lock_revision(&parent, spec)?;
        // Another process may have finished the snapshot while this one waited for the lock.
        if path_exists(&destination)? {
            return Ok(verified(destination, spec)?);
        }
        remove_abandoned_staging(&parent, spec.revision, SystemTime::now());

        let staging = staging_dir(models_root, spec);
        fs::create_dir_all(&staging).map_err(|error| {
            format!(
                "create model staging directory {}: {error}",
                staging.display()
            )
        })?;
        eprintln!(
            "citadeldb-mcp: pulling '{}' at {} from huggingface.co",
            spec.repo, spec.revision
        );
        let mut files = Vec::with_capacity(spec.files.len());
        for artifact in &spec.files {
            let url = hub_url(spec, artifact.name);
            let target = staging.join(artifact.name);
            files.push(download_artifact(&mut fetch, &url, &target, artifact)?);
        }
        write_manifest(&staging, spec, files)?;

        match fs::rename(&staging, &destination) {
            Ok(()) => Ok(destination),
            // A release that downloads without the lock finalized the same snapshot first.
            Err(finalize_error) if path_exists(&destination)? => {
                verify_snapshot(&destination, spec).map_err(|winner_error| {
                    format!(
                        "finalize model snapshot {}: {finalize_error}; the concurrently finalized \
                         snapshot is invalid: {winner_error}",
                        destination.display()
                    )
                })?;
                fs::remove_dir_all(&staging)
                    .map_err(|error| format!("remove {}: {error}", staging.display()))?;
                Ok(destination)
            }
            Err(error) => Err(PullError::Failed(format!(
                "finalize model snapshot {}: {error}",
                destination.display()
            ))),
        }
    }

    /// The snapshot at `destination`, once it passes verification.
    fn verified(destination: PathBuf, spec: &SnapshotSpec) -> Result<PathBuf, String> {
        verify_snapshot(&destination, spec)
            .map_err(|error| invalid_snapshot_error(&destination, spec, &error))?;
        Ok(destination)
    }

    /// The lock one download of this revision holds; it ends with the returned handle.
    fn lock_revision(parent: &Path, spec: &SnapshotSpec) -> Result<File, String> {
        let path = parent.join(format!(".{}.lock", spec.revision));
        let failed = |error: std::io::Error| format!("lock {}: {error}", path.display());
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(failed)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                eprintln!(
                    "citadeldb-mcp: another process is downloading '{}'; waiting for it",
                    spec.name
                );
                file.lock().map_err(failed)?;
            }
            Err(TryLockError::Error(error)) => return Err(failed(error)),
        }
        Ok(file)
    }

    /// Remove the per-process staging folders of earlier releases that nothing wrote to for a day.
    fn remove_abandoned_staging(parent: &Path, revision: &str, now: SystemTime) {
        let prefix = format!(".{revision}.partial-");
        let Ok(entries) = fs::read_dir(parent) else {
            return;
        };
        for path in entries.flatten().map(|entry| entry.path()) {
            let per_process = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&prefix));
            let abandoned = per_process
                && last_write(&path)
                    .and_then(|written| now.duration_since(written).ok())
                    .is_some_and(|idle| idle >= ABANDONED_AFTER);
            if abandoned {
                if let Err(error) = fs::remove_dir_all(&path) {
                    eprintln!("citadeldb-mcp: remove {}: {error}", path.display());
                }
            }
        }
    }

    /// The latest write to a folder's files, or to the folder itself while it is empty.
    fn last_write(dir: &Path) -> Option<SystemTime> {
        let written = |metadata: fs::Metadata| metadata.modified().ok();
        fs::read_dir(dir)
            .ok()?
            .flatten()
            .filter_map(|entry| written(entry.metadata().ok()?))
            .max()
            .or_else(|| written(fs::metadata(dir).ok()?))
    }

    /// Bring one staged artifact to its pinned content, continuing the bytes already saved.
    fn download_artifact<F>(
        fetch: &mut F,
        url: &str,
        target: &Path,
        expected: &ArtifactSpec,
    ) -> Result<ManifestArtifact, PullError>
    where
        F: FnMut(&str, u64) -> Result<FetchResponse, String>,
    {
        let mut partial = Partial::open(target, expected)?;
        if partial.size < expected.size {
            let response = fetch(url, partial.size)?;
            match response.offset {
                // The host sent the whole file: the saved bytes are not part of this answer.
                0 => partial.restart()?,
                offset if offset != partial.size => {
                    return Err(PullError::Failed(format!(
                        "GET {url}: asked from byte {}, answered from byte {offset}",
                        partial.size
                    )));
                }
                _ => {}
            }
            partial.append(response.reader, url)?;
        }
        partial.finish()
    }

    fn snapshot_dir(models_root: &Path, spec: &SnapshotSpec) -> PathBuf {
        models_root.join(spec.name).join(spec.revision)
    }

    /// Where one pull at a time assembles the snapshot before it is renamed into place.
    fn staging_dir(models_root: &Path, spec: &SnapshotSpec) -> PathBuf {
        models_root
            .join(spec.name)
            .join(format!(".{}.partial", spec.revision))
    }

    fn path_exists(path: &Path) -> Result<bool, String> {
        match fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(format!("inspect {}: {error}", path.display())),
        }
    }

    fn legacy_cache_exists(models_root: &Path, spec: &SnapshotSpec) -> Result<bool, String> {
        let legacy = models_root.join(spec.name);
        for artifact in &spec.files {
            if path_exists(&legacy.join(artifact.name))? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn invalid_snapshot_error(dir: &Path, spec: &SnapshotSpec, detail: &str) -> String {
        format!(
            "cached {} '{}' at {} is invalid: {detail}; remove that revision directory and run \
             `citadeldb-mcp pull {}` again",
            spec.kind.label(),
            spec.name,
            dir.display(),
            spec.name
        )
    }

    fn hub_url(spec: &SnapshotSpec, file: &str) -> String {
        format!(
            "https://huggingface.co/{}/resolve/{}/{}",
            spec.repo, spec.revision, file
        )
    }

    fn hub_agent(stall_limit: Duration) -> ureq::Agent {
        ureq::AgentBuilder::new().timeout_read(stall_limit).build()
    }

    /// Ask for the file from `offset` on; a host without range support answers with all of it.
    fn fetch_url(agent: &ureq::Agent, url: &str, offset: u64) -> Result<FetchResponse, String> {
        let mut request = agent.get(url);
        if offset > 0 {
            request = request.set("Range", &format!("bytes={offset}-"));
        }
        let response = request
            .call()
            .map_err(|error| format!("GET {url}: {error}"))?;
        let offset = if response.status() == 206 {
            range_start(response.header("Content-Range"))
                .ok_or_else(|| format!("GET {url}: a partial answer without its position"))?
        } else {
            0
        };
        Ok(FetchResponse {
            reader: response.into_reader(),
            offset,
        })
    }

    /// The first position of a `Content-Range: bytes <first>-<last>/<size>` header.
    fn range_start(header: Option<&str>) -> Option<u64> {
        let (first, _) = header?.strip_prefix("bytes ")?.split_once('-')?;
        first.parse().ok()
    }

    fn write_manifest(
        dir: &Path,
        spec: &SnapshotSpec,
        files: Vec<ManifestArtifact>,
    ) -> Result<(), String> {
        let manifest = SnapshotManifest {
            version: MANIFEST_VERSION,
            name: spec.name.to_string(),
            kind: spec.kind,
            repo: spec.repo.to_string(),
            revision: spec.revision.to_string(),
            files,
        };
        let mut bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|error| format!("serialize model manifest: {error}"))?;
        bytes.push(b'\n');
        let path = dir.join(MANIFEST_FILE);
        // An attempt that ended between this write and the rename left a manifest here.
        let mut file =
            File::create(&path).map_err(|error| format!("create {}: {error}", path.display()))?;
        file.write_all(&bytes)
            .map_err(|error| format!("write {}: {error}", path.display()))?;
        file.sync_all()
            .map_err(|error| format!("sync {}: {error}", path.display()))?;
        Ok(())
    }

    fn verify_snapshot(dir: &Path, spec: &SnapshotSpec) -> Result<(), String> {
        let manifest = read_validated_manifest(dir, spec)?;
        for (expected, recorded) in spec.files.iter().zip(&manifest.files) {
            verify_artifact(dir, expected, recorded)?;
        }
        Ok(())
    }

    fn read_validated_manifest(
        dir: &Path,
        spec: &SnapshotSpec,
    ) -> Result<SnapshotManifest, String> {
        verify_directory_shape(dir, spec)?;
        let path = dir.join(MANIFEST_FILE);
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| format!("read manifest metadata {}: {error}", path.display()))?;
        if !metadata.file_type().is_file() {
            return Err(format!("manifest {} is not a regular file", path.display()));
        }
        if metadata.len() > MAX_MANIFEST_BYTES {
            return Err(format!(
                "manifest {} is too large: {} bytes",
                path.display(),
                metadata.len()
            ));
        }
        let bytes = fs::read(&path)
            .map_err(|error| format!("read manifest {}: {error}", path.display()))?;
        let manifest: SnapshotManifest = serde_json::from_slice(&bytes)
            .map_err(|error| format!("parse manifest {}: {error}", path.display()))?;
        validate_manifest(&manifest, spec)?;
        Ok(manifest)
    }

    fn verify_directory_shape(dir: &Path, spec: &SnapshotSpec) -> Result<(), String> {
        let metadata = fs::symlink_metadata(dir)
            .map_err(|error| format!("read snapshot metadata {}: {error}", dir.display()))?;
        if !metadata.file_type().is_dir() {
            return Err(format!("snapshot {} is not a directory", dir.display()));
        }
        let mut seen = [false; 4];
        for entry in fs::read_dir(dir)
            .map_err(|error| format!("list snapshot {}: {error}", dir.display()))?
        {
            let entry =
                entry.map_err(|error| format!("list snapshot {}: {error}", dir.display()))?;
            let file_type = entry.file_type().map_err(|error| {
                format!("inspect snapshot entry {}: {error}", entry.path().display())
            })?;
            if !file_type.is_file() {
                return Err(format!(
                    "snapshot entry {} is not a regular file",
                    entry.path().display()
                ));
            }
            let name = entry.file_name();
            let name = name.to_str().ok_or_else(|| {
                format!(
                    "snapshot entry {} is not valid UTF-8",
                    entry.path().display()
                )
            })?;
            let index = if name == MANIFEST_FILE {
                3
            } else {
                spec.files
                    .iter()
                    .position(|expected| expected.name == name)
                    .ok_or_else(|| format!("unexpected file '{}' in {}", name, dir.display()))?
            };
            seen[index] = true;
        }
        for (index, present) in seen.into_iter().enumerate() {
            if !present {
                let name = if index == 3 {
                    MANIFEST_FILE
                } else {
                    spec.files[index].name
                };
                return Err(format!("snapshot is missing {name}"));
            }
        }
        Ok(())
    }

    fn validate_manifest(manifest: &SnapshotManifest, spec: &SnapshotSpec) -> Result<(), String> {
        if manifest.version != MANIFEST_VERSION {
            return Err(format!(
                "unsupported manifest version {}; expected {MANIFEST_VERSION}",
                manifest.version
            ));
        }
        if manifest.name != spec.name
            || manifest.kind != spec.kind
            || manifest.repo != spec.repo
            || manifest.revision != spec.revision
        {
            return Err(format!(
                "manifest identity does not match catalog entry '{}@{}'",
                spec.repo, spec.revision
            ));
        }
        if manifest.files.len() != spec.files.len() {
            return Err(format!(
                "manifest has {} files; expected {}",
                manifest.files.len(),
                spec.files.len()
            ));
        }
        for (recorded, expected) in manifest.files.iter().zip(&spec.files) {
            if recorded.name != expected.name
                || recorded.size != expected.size
                || recorded.sha256 != expected.sha256
            {
                return Err(format!(
                    "manifest entry for '{}' does not match the pinned catalog",
                    expected.name
                ));
            }
            if !is_lower_hex(&recorded.blake3, 64) {
                return Err(format!(
                    "manifest entry for '{}' has an invalid BLAKE3 digest",
                    expected.name
                ));
            }
        }
        Ok(())
    }

    fn verify_artifact(
        dir: &Path,
        expected: &ArtifactSpec,
        recorded: &ManifestArtifact,
    ) -> Result<(), String> {
        let path = dir.join(expected.name);
        let file =
            File::open(&path).map_err(|error| format!("open {}: {error}", path.display()))?;
        let mut reader = BufReader::new(file);
        let mut sha256 = Sha256::new();
        let mut blake3 = blake3::Hasher::new();
        let mut size = 0u64;
        let mut buffer = [0u8; COPY_BUFFER_BYTES];
        loop {
            let read = reader
                .read(&mut buffer)
                .map_err(|error| format!("read {}: {error}", path.display()))?;
            if read == 0 {
                break;
            }
            size = size
                .checked_add(read as u64)
                .ok_or_else(|| format!("file size overflow for {}", path.display()))?;
            if size > expected.size {
                return Err(format!(
                    "{} is larger than the pinned size of {} bytes",
                    expected.name, expected.size
                ));
            }
            sha256.update(&buffer[..read]);
            blake3.update(&buffer[..read]);
        }
        validate_hashes(
            expected,
            recorded,
            size,
            &hex_lower(&sha256.finalize()),
            &blake3.finalize().to_hex(),
        )
    }

    /// The file, whose SHA-256 was computed as it was read and is not computed again to load it.
    fn read_validated_artifact(
        dir: &Path,
        expected: &ArtifactSpec,
        recorded: &ManifestArtifact,
    ) -> Result<ModelFile<'static>, String> {
        let path = dir.join(expected.name);
        let file =
            ModelFile::read(&path).map_err(|error| format!("read {}: {error}", path.display()))?;
        let size = u64::try_from(file.bytes().len())
            .map_err(|_| format!("file size does not fit u64 for {}", path.display()))?;
        // On every core: the weights are over a gigabyte, and the digest is the same.
        let actual_blake3 = blake3::Hasher::new()
            .update_rayon(file.bytes())
            .finalize()
            .to_hex();
        validate_hashes(expected, recorded, size, &file.sha256(), &actual_blake3)?;
        Ok(file)
    }

    fn validate_hashes(
        expected: &ArtifactSpec,
        recorded: &ManifestArtifact,
        size: u64,
        sha256: &str,
        blake3: &str,
    ) -> Result<(), String> {
        if size != expected.size {
            return Err(format!(
                "{} has the wrong size: expected {}, got {size}",
                expected.name, expected.size
            ));
        }
        if sha256 != expected.sha256 {
            return Err(format!(
                "{} failed SHA-256 verification: expected {}, got {sha256}",
                expected.name, expected.sha256
            ));
        }
        if blake3 != recorded.blake3 {
            return Err(format!(
                "{} failed BLAKE3 verification: expected {}, got {blake3}",
                expected.name, recorded.blake3
            ));
        }
        Ok(())
    }

    fn hex_lower(bytes: &[u8]) -> String {
        let mut output = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            write!(&mut output, "{byte:02x}").expect("writing to a String cannot fail");
        }
        output
    }

    fn is_lower_hex(value: &str, len: usize) -> bool {
        value.len() == len
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::model_cache::{reranker_snapshot, ModelKind, SnapshotSpec, SNAPSHOTS};
        use std::collections::HashSet;
        use std::io::Cursor;
        use std::net::{Ipv4Addr, TcpListener, TcpStream};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{mpsc, Arc, Mutex};
        use std::thread::JoinHandle;

        const TEST_CONFIG: &[u8] = b"config";
        const TEST_TOKENIZER: &[u8] = b"tokenizer";
        const TEST_WEIGHTS: &[u8] = b"weights";
        const TEST_SPEC: SnapshotSpec = SnapshotSpec {
            name: "test-model",
            kind: ModelKind::Embedder,
            repo: "example/test-model",
            revision: "0123456789abcdef0123456789abcdef01234567",
            files: [
                ArtifactSpec {
                    name: "config.json",
                    size: 6,
                    sha256: "b79606fb3afea5bd1609ed40b622142f1c98125abcfe89a76a661b0e8e343910",
                },
                ArtifactSpec {
                    name: "tokenizer.json",
                    size: 9,
                    sha256: "5f97e3774c51edd1d63706c2ec3826c564a067794770cdab0f8c4797971cacf9",
                },
                ArtifactSpec {
                    name: "model.safetensors",
                    size: 7,
                    sha256: "9a129038d9a00aed0cf6a7ea059ca50a813449061ab87848cf1a13eafdf33b2c",
                },
            ],
        };

        fn body_for_url(url: &str) -> Vec<u8> {
            if url.ends_with("/config.json") {
                TEST_CONFIG.to_vec()
            } else if url.ends_with("/tokenizer.json") {
                TEST_TOKENIZER.to_vec()
            } else if url.ends_with("/model.safetensors") {
                TEST_WEIGHTS.to_vec()
            } else {
                panic!("unexpected URL {url}");
            }
        }

        fn fetch_bytes(bytes: Vec<u8>) -> FetchResponse {
            FetchResponse {
                reader: Box::new(Cursor::new(bytes)),
                offset: 0,
            }
        }

        /// The answer of a host that continues from the position it was asked for.
        fn fetch_rest(url: &str, offset: u64) -> FetchResponse {
            let rest = body_for_url(url).split_off(usize::try_from(offset).unwrap());
            FetchResponse {
                reader: Box::new(Cursor::new(rest)),
                offset,
            }
        }

        fn pull_test_snapshot(root: &Path) -> PathBuf {
            pull_snapshot_with(root, &TEST_SPEC, |url, _| {
                Ok(fetch_bytes(body_for_url(url)))
            })
            .unwrap()
        }

        fn staging_dir(root: &Path) -> PathBuf {
            super::staging_dir(root, &TEST_SPEC)
        }

        /// What the staging folder holds of one artifact: nothing while the file is absent.
        fn staged(root: &Path, name: &str) -> Vec<u8> {
            match fs::read(staging_dir(root).join(name)) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(error) => panic!("read staged {name}: {error}"),
            }
        }

        /// A connection that delivers `wei` and then fails.
        struct Broken(Cursor<&'static [u8]>, std::io::ErrorKind);

        impl Read for Broken {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                match self.0.read(buffer)? {
                    0 => Err(self.1.into()),
                    read => Ok(read),
                }
            }
        }

        /// A pull whose download of the weights fails with `failure` after `wei`.
        fn interrupt_the_weights(root: &Path, failure: std::io::ErrorKind) -> String {
            pull_snapshot_with(root, &TEST_SPEC, |url, _| {
                Ok(if url.ends_with("/model.safetensors") {
                    FetchResponse {
                        reader: Box::new(Broken(Cursor::new(b"wei"), failure)),
                        offset: 0,
                    }
                } else {
                    fetch_bytes(body_for_url(url))
                })
            })
            .unwrap_err()
            .to_string()
        }

        /// A host that reads one request, lets `answer` reply, and hands the request back.
        fn host(
            answer: impl FnOnce(&mut TcpStream) + Send + 'static,
        ) -> (String, JoinHandle<String>) {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let address = format!("http://{}", listener.local_addr().unwrap());
            let served = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut byte = [0u8];
                while !request.ends_with(b"\r\n\r\n") {
                    stream.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                answer(&mut stream);
                String::from_utf8(request).unwrap().to_ascii_lowercase()
            });
            (address, served)
        }

        fn read_all(response: FetchResponse) -> std::io::Result<Vec<u8>> {
            let mut body = Vec::new();
            let mut reader = response.reader;
            reader.read_to_end(&mut body)?;
            Ok(body)
        }

        #[test]
        fn catalog_pins_every_artifact_to_a_full_revision_and_sha256() {
            assert_eq!(SNAPSHOTS.len(), 7);
            let expected = [
                ("e5-large", "4dc6d853a804b9c8886ede6dda8a073b7dc08a81"),
                ("e5-large-v2", "f169b11e22de13617baa190a028a32f3493550b6"),
                ("bge-small", "5c38ec7c405ec4b44b94cc5a9bb96e735b38267a"),
                ("bge-base", "a5beb1e3e68b9ab74eb54cfd186867f64f240e1a"),
                ("bge-large", "d4aa6901d3a41ba39fb536a557fa166f842b0e09"),
                ("minilm", "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"),
                (
                    "ms-marco-minilm",
                    "233902d25c440f23af6f7d6e94d2946bac0bee0a",
                ),
            ];
            let mut names = HashSet::new();
            let mut catalog_digest = Sha256::new();
            for (spec, (name, revision)) in SNAPSHOTS.iter().zip(expected) {
                assert_eq!(spec.name, name);
                assert_eq!(spec.revision, revision);
                assert!(names.insert(spec.name), "duplicate catalog name");
                assert!(is_lower_hex(spec.revision, 40));
                assert_eq!(spec.files.len(), 3);
                for value in [spec.name, spec.kind.label(), spec.repo, spec.revision] {
                    catalog_digest.update((value.len() as u64).to_le_bytes());
                    catalog_digest.update(value.as_bytes());
                }
                for file in &spec.files {
                    assert!(file.size > 0);
                    assert!(is_lower_hex(file.sha256, 64));
                    catalog_digest.update((file.name.len() as u64).to_le_bytes());
                    catalog_digest.update(file.name.as_bytes());
                    catalog_digest.update(file.size.to_le_bytes());
                    catalog_digest.update(file.sha256.as_bytes());
                }
            }
            assert_eq!(
                hex_lower(&catalog_digest.finalize()),
                "43264317674b437f2ea23174a2aa23f5b8490ec418203c269eb01cdbf4f45786"
            );
        }

        #[test]
        fn urls_use_one_immutable_revision_and_never_main() {
            for file in &TEST_SPEC.files {
                let url = hub_url(&TEST_SPEC, file.name);
                assert!(url.contains(TEST_SPEC.revision));
                assert!(!url.contains("/resolve/main/"));
            }
            assert_eq!(
                hub_url(&TEST_SPEC, "model.safetensors"),
                "https://huggingface.co/example/test-model/resolve/\
                 0123456789abcdef0123456789abcdef01234567/model.safetensors"
            );
        }

        #[test]
        fn pull_makes_the_snapshot_visible_only_after_every_file_is_verified() {
            let temp = tempfile::tempdir().unwrap();
            let final_dir = snapshot_dir(temp.path(), &TEST_SPEC);
            let urls = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::clone(&urls);
            let pulled = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, _| {
                assert!(
                    !final_dir.exists(),
                    "staging became visible before finalization"
                );
                seen.lock().unwrap().push(url.to_string());
                Ok(fetch_bytes(body_for_url(url)))
            })
            .unwrap();
            assert_eq!(pulled, final_dir);
            assert!(final_dir.join(MANIFEST_FILE).is_file());
            assert_eq!(urls.lock().unwrap().len(), 3);

            let loaded = load_snapshot(temp.path(), &TEST_SPEC).unwrap();
            assert_eq!(loaded.config.bytes(), TEST_CONFIG);
            assert_eq!(loaded.tokenizer.bytes(), TEST_TOKENIZER);
            assert_eq!(loaded.weights.bytes(), TEST_WEIGHTS);
            assert_eq!(loaded.dir, final_dir);
        }

        #[test]
        fn a_failed_download_is_never_finalized_and_keeps_its_finished_files() {
            for failed_index in 0..3 {
                let temp = tempfile::tempdir().unwrap();
                let mut index = 0usize;
                let error = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, _| {
                    let current = index;
                    index += 1;
                    if current == failed_index {
                        Err(format!("injected failure for {url}"))
                    } else {
                        Ok(fetch_bytes(body_for_url(url)))
                    }
                })
                .unwrap_err()
                .to_string();
                assert!(error.contains("injected failure"), "{error}");
                assert!(!snapshot_dir(temp.path(), &TEST_SPEC).exists());
                for (position, file) in TEST_SPEC.files.iter().enumerate() {
                    let finished = if position < failed_index {
                        body_for_url(&hub_url(&TEST_SPEC, file.name))
                    } else {
                        Vec::new()
                    };
                    assert_eq!(staged(temp.path(), file.name), finished, "{}", file.name);
                }

                let mut asked = Vec::new();
                pull_snapshot_with(temp.path(), &TEST_SPEC, |url, offset| {
                    asked.push(url.to_string());
                    Ok(fetch_rest(url, offset))
                })
                .unwrap();
                let missing: Vec<_> = TEST_SPEC.files[failed_index..]
                    .iter()
                    .map(|file| hub_url(&TEST_SPEC, file.name))
                    .collect();
                assert_eq!(asked, missing, "a finished file is not fetched again");
                load_snapshot(temp.path(), &TEST_SPEC).unwrap();
            }
        }

        #[test]
        fn a_download_that_ends_early_keeps_its_bytes() {
            let temp = tempfile::tempdir().unwrap();
            let error = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, _| {
                Ok(fetch_bytes(if url.ends_with("/model.safetensors") {
                    b"weight".to_vec()
                } else {
                    body_for_url(url)
                }))
            })
            .unwrap_err();
            assert!(matches!(error, PullError::Failed(_)), "{error}");
            assert!(
                error.to_string().contains("stopped at 6 of 7 bytes"),
                "{error}"
            );
            assert!(!snapshot_dir(temp.path(), &TEST_SPEC).exists());
            assert_eq!(staged(temp.path(), "model.safetensors"), b"weight");
        }

        #[test]
        fn a_download_with_wrong_bytes_is_emptied() {
            for (corrupt, expected_error) in [
                (b"weights!".to_vec(), "larger than"),
                (b"weightx".to_vec(), "SHA-256"),
            ] {
                let temp = tempfile::tempdir().unwrap();
                let error = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, _| {
                    Ok(fetch_bytes(if url.ends_with("/model.safetensors") {
                        corrupt.clone()
                    } else {
                        body_for_url(url)
                    }))
                })
                .unwrap_err();
                assert!(matches!(error, PullError::WrongContent(_)), "{error}");
                assert!(error.to_string().contains(expected_error), "{error}");
                assert!(!snapshot_dir(temp.path(), &TEST_SPEC).exists());
                assert!(staged(temp.path(), "model.safetensors").is_empty());
                assert_eq!(staged(temp.path(), "tokenizer.json"), TEST_TOKENIZER);
            }
        }

        #[test]
        fn an_interrupted_download_continues_from_its_saved_bytes() {
            let temp = tempfile::tempdir().unwrap();
            let error = interrupt_the_weights(temp.path(), std::io::ErrorKind::ConnectionReset);
            assert!(error.contains("connection reset"), "{error}");
            assert_eq!(staged(temp.path(), "model.safetensors"), b"wei");

            let mut asked = Vec::new();
            pull_snapshot_with(temp.path(), &TEST_SPEC, |url, offset| {
                asked.push((url.to_string(), offset));
                Ok(fetch_rest(url, offset))
            })
            .unwrap();
            assert_eq!(asked, [(hub_url(&TEST_SPEC, "model.safetensors"), 3)]);
            let loaded = load_snapshot(temp.path(), &TEST_SPEC).unwrap();
            assert_eq!(loaded.weights.bytes(), TEST_WEIGHTS);
        }

        #[test]
        fn a_connection_that_goes_silent_keeps_its_bytes() {
            let temp = tempfile::tempdir().unwrap();
            let error = interrupt_the_weights(temp.path(), std::io::ErrorKind::TimedOut);
            assert!(error.contains("the connection went silent"), "{error}");
            assert_eq!(staged(temp.path(), "model.safetensors"), b"wei");
        }

        #[test]
        fn a_host_that_sends_the_whole_file_replaces_the_saved_bytes() {
            let temp = tempfile::tempdir().unwrap();
            interrupt_the_weights(temp.path(), std::io::ErrorKind::ConnectionReset);

            pull_test_snapshot(temp.path());
            let loaded = load_snapshot(temp.path(), &TEST_SPEC).unwrap();
            assert_eq!(loaded.weights.bytes(), TEST_WEIGHTS);
        }

        #[test]
        fn saved_bytes_that_fail_verification_are_dropped() {
            let temp = tempfile::tempdir().unwrap();
            fs::create_dir_all(staging_dir(temp.path())).unwrap();
            fs::write(staging_dir(temp.path()).join("model.safetensors"), b"xxx").unwrap();

            let error = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, offset| {
                Ok(fetch_rest(url, offset))
            })
            .unwrap_err();
            assert!(matches!(error, PullError::WrongContent(_)), "{error}");
            assert!(error.to_string().contains("SHA-256"), "{error}");
            assert!(staged(temp.path(), "model.safetensors").is_empty());

            pull_snapshot_with(temp.path(), &TEST_SPEC, |url, offset| {
                Ok(fetch_rest(url, offset))
            })
            .unwrap();
            load_snapshot(temp.path(), &TEST_SPEC).unwrap();
        }

        #[test]
        fn an_answer_from_another_position_is_refused() {
            let temp = tempfile::tempdir().unwrap();
            interrupt_the_weights(temp.path(), std::io::ErrorKind::ConnectionReset);

            let error = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, _| {
                Ok(FetchResponse {
                    offset: 5,
                    ..fetch_bytes(body_for_url(url))
                })
            })
            .unwrap_err()
            .to_string();
            assert!(
                error.contains("asked from byte 3, answered from byte 5"),
                "{error}"
            );
            assert_eq!(staged(temp.path(), "model.safetensors"), b"wei");
        }

        #[test]
        fn a_finished_staging_folder_is_finalized_without_a_download() {
            let temp = tempfile::tempdir().unwrap();
            let staging = staging_dir(temp.path());
            fs::create_dir_all(&staging).unwrap();
            for file in &TEST_SPEC.files {
                let body = body_for_url(&hub_url(&TEST_SPEC, file.name));
                fs::write(staging.join(file.name), body).unwrap();
            }
            // The manifest of an attempt that ended between writing it and the rename.
            fs::write(staging.join(MANIFEST_FILE), b"left behind").unwrap();

            pull_snapshot_with(temp.path(), &TEST_SPEC, |_, _| {
                panic!("every file is already in the staging folder")
            })
            .unwrap();
            load_snapshot(temp.path(), &TEST_SPEC).unwrap();
        }

        #[test]
        fn a_valid_snapshot_makes_pull_idempotent_without_network() {
            let temp = tempfile::tempdir().unwrap();
            let expected = pull_test_snapshot(temp.path());
            let actual = pull_snapshot_with(temp.path(), &TEST_SPEC, |_, _| {
                panic!("a valid immutable snapshot must not be downloaded twice")
            })
            .unwrap();
            assert_eq!(actual, expected);
        }

        #[test]
        fn concurrent_pulls_share_one_download() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().to_path_buf();
            let fetched = Arc::new(AtomicUsize::new(0));
            let (entered, first_is_downloading) = mpsc::channel();
            let (resume, may_continue) = mpsc::channel::<()>();

            let first = {
                let (root, fetched) = (root.clone(), Arc::clone(&fetched));
                std::thread::spawn(move || {
                    pull_snapshot_with(&root, &TEST_SPEC, |url, _| {
                        if fetched.fetch_add(1, Ordering::SeqCst) == 0 {
                            entered.send(()).unwrap();
                            may_continue.recv().unwrap();
                        }
                        Ok(fetch_bytes(body_for_url(url)))
                    })
                })
            };
            first_is_downloading.recv().unwrap();
            let second = {
                let (root, fetched) = (root.clone(), Arc::clone(&fetched));
                std::thread::spawn(move || {
                    pull_snapshot_with(&root, &TEST_SPEC, |url, _| {
                        fetched.fetch_add(1, Ordering::SeqCst);
                        Ok(fetch_bytes(body_for_url(url)))
                    })
                })
            };
            // Long enough for the second pull to start a download of its own, if it could.
            std::thread::sleep(Duration::from_millis(300));
            assert_eq!(fetched.load(Ordering::SeqCst), 1);
            resume.send(()).unwrap();

            let left = first.join().unwrap().unwrap();
            let right = second.join().unwrap().unwrap();
            assert_eq!(left, right);
            assert_eq!(fetched.load(Ordering::SeqCst), TEST_SPEC.files.len());
            load_snapshot(&root, &TEST_SPEC).unwrap();
            assert!(!staging_dir(&root).exists());
        }

        #[test]
        fn a_snapshot_finalized_by_a_process_without_the_lock_is_accepted() {
            let elsewhere = tempfile::tempdir().unwrap();
            let finished = pull_test_snapshot(elsewhere.path());
            let temp = tempfile::tempdir().unwrap();
            let destination = snapshot_dir(temp.path(), &TEST_SPEC);

            let pulled = pull_snapshot_with(temp.path(), &TEST_SPEC, |url, _| {
                if url.ends_with("/model.safetensors") {
                    fs::create_dir(&destination).unwrap();
                    for entry in fs::read_dir(&finished).unwrap() {
                        let entry = entry.unwrap();
                        fs::copy(entry.path(), destination.join(entry.file_name())).unwrap();
                    }
                }
                Ok(fetch_bytes(body_for_url(url)))
            })
            .unwrap();
            assert_eq!(pulled, destination);
            load_snapshot(temp.path(), &TEST_SPEC).unwrap();
            assert!(!staging_dir(temp.path()).exists());
        }

        #[test]
        fn per_process_staging_is_removed_once_nothing_wrote_to_it_for_a_day() {
            let temp = tempfile::tempdir().unwrap();
            let parent = temp.path();
            let revision = TEST_SPEC.revision;
            let with_file = parent.join(format!(".{revision}.partial-7-0"));
            let empty = parent.join(format!(".{revision}.partial-7-1"));
            let current = parent.join(format!(".{revision}.partial"));
            let other_revision = parent.join(format!(".{}.partial-7-0", "f".repeat(40)));
            for dir in [&with_file, &empty, &current, &other_revision] {
                fs::create_dir(dir).unwrap();
            }
            fs::write(with_file.join("model.safetensors"), b"wei").unwrap();
            let minute = Duration::from_secs(60);
            let now = SystemTime::now();

            remove_abandoned_staging(parent, revision, now + ABANDONED_AFTER - minute);
            assert!(with_file.exists() && empty.exists());

            remove_abandoned_staging(parent, revision, now + ABANDONED_AFTER + minute);
            assert!(!with_file.exists() && !empty.exists());
            assert!(current.exists() && other_revision.exists());
        }

        #[test]
        fn a_pull_removes_abandoned_staging() {
            let temp = tempfile::tempdir().unwrap();
            let abandoned = temp
                .path()
                .join(TEST_SPEC.name)
                .join(format!(".{}.partial-7-0", TEST_SPEC.revision));
            fs::create_dir_all(&abandoned).unwrap();
            let file = File::create(abandoned.join("model.safetensors")).unwrap();
            file.set_modified(SystemTime::now() - ABANDONED_AFTER * 2)
                .unwrap();
            drop(file);

            pull_test_snapshot(temp.path());
            assert!(!abandoned.exists());
        }

        #[test]
        fn a_continued_fetch_asks_for_the_missing_bytes() {
            let (address, served) = host(|stream| {
                stream
                    .write_all(
                        b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 3-6/7\r\n\
                          Content-Length: 4\r\n\r\nghts",
                    )
                    .unwrap();
            });
            let url = format!("{address}/weights");
            let response =
                fetch_url(&hub_agent(STALL_LIMIT), &url, 3).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(response.offset, 3);
            assert_eq!(read_all(response).unwrap(), b"ghts");
            assert!(served.join().unwrap().contains("range: bytes=3-\r\n"));
        }

        #[test]
        fn a_first_fetch_asks_for_the_whole_file() {
            let (address, served) = host(|stream| {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\nweights")
                    .unwrap();
            });
            let url = format!("{address}/weights");
            let response =
                fetch_url(&hub_agent(STALL_LIMIT), &url, 0).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(response.offset, 0);
            assert_eq!(read_all(response).unwrap(), b"weights");
            assert!(!served.join().unwrap().contains("range:"));
        }

        #[test]
        fn a_host_that_ignores_the_range_is_read_from_the_start() {
            let (address, served) = host(|stream| {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\nweights")
                    .unwrap();
            });
            let url = format!("{address}/weights");
            let response =
                fetch_url(&hub_agent(STALL_LIMIT), &url, 3).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(response.offset, 0);
            assert_eq!(read_all(response).unwrap(), b"weights");
            assert!(served.join().unwrap().contains("range: bytes=3-\r\n"));
        }

        #[test]
        fn a_redirect_carries_the_range_to_the_next_host() {
            let (storage, stored) = host(|stream| {
                stream
                    .write_all(
                        b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 3-6/7\r\n\
                          Content-Length: 4\r\n\r\nghts",
                    )
                    .unwrap();
            });
            let (address, served) = host(move |stream| {
                write!(
                    stream,
                    "HTTP/1.1 302 Found\r\nLocation: {storage}/blob\r\nContent-Length: 0\r\n\r\n"
                )
                .unwrap();
            });
            let url = format!("{address}/weights");
            let response =
                fetch_url(&hub_agent(STALL_LIMIT), &url, 3).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(response.offset, 3);
            assert_eq!(read_all(response).unwrap(), b"ghts");
            served.join().unwrap();
            assert!(stored.join().unwrap().contains("range: bytes=3-\r\n"));
        }

        #[test]
        fn a_partial_answer_without_its_position_is_refused() {
            let (address, served) = host(|stream| {
                stream
                    .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\n\r\nghts")
                    .unwrap();
            });
            let url = format!("{address}/weights");
            let error = fetch_url(&hub_agent(STALL_LIMIT), &url, 3)
                .err()
                .expect("a position is required");
            assert!(error.contains("without its position"), "{error}");
            served.join().unwrap();
        }

        #[test]
        fn a_host_that_goes_silent_ends_the_read() {
            let (address, served) = host(|stream| {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\nwe")
                    .unwrap();
                // Keeps the connection open without a byte until the client gives up.
                let _ = stream.read(&mut [0u8]);
            });
            let (done, finished) = mpsc::channel();
            std::thread::spawn(move || {
                let agent = hub_agent(Duration::from_millis(200));
                let response = fetch_url(&agent, &format!("{address}/weights"), 0)
                    .unwrap_or_else(|error| panic!("{error}"));
                let _ = done.send(read_all(response));
            });
            let error = finished
                .recv_timeout(Duration::from_secs(10))
                .expect("the read of a silent connection never ended")
                .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
            served.join().unwrap();
        }

        #[test]
        fn a_changed_cached_file_is_refused_and_never_repaired_implicitly() {
            let temp = tempfile::tempdir().unwrap();
            let dir = pull_test_snapshot(temp.path());
            fs::write(dir.join("model.safetensors"), b"weightx").unwrap();

            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("SHA-256"), "{error}");
            assert!(error.contains("remove that revision directory"), "{error}");
            let error = pull_snapshot_with(temp.path(), &TEST_SPEC, |_, _| {
                panic!("an invalid immutable snapshot must not be overwritten")
            })
            .unwrap_err()
            .to_string();
            assert!(error.contains("SHA-256"), "{error}");
        }

        #[test]
        fn progress_counts_the_bytes_a_pull_has_saved() {
            let temp = tempfile::tempdir().unwrap();
            assert_eq!(total_bytes(&TEST_SPEC), 22);
            assert!(!snapshot_present(temp.path(), &TEST_SPEC).unwrap());
            assert_eq!(saved_bytes(temp.path(), &TEST_SPEC), 0);

            interrupt_the_weights(temp.path(), std::io::ErrorKind::ConnectionReset);
            assert!(!snapshot_present(temp.path(), &TEST_SPEC).unwrap());
            assert_eq!(saved_bytes(temp.path(), &TEST_SPEC), 6 + 9 + 3);

            pull_test_snapshot(temp.path());
            assert!(snapshot_present(temp.path(), &TEST_SPEC).unwrap());
            assert_eq!(saved_bytes(temp.path(), &TEST_SPEC), 22);
        }

        #[test]
        fn a_manifest_with_the_wrong_identity_is_refused() {
            let temp = tempfile::tempdir().unwrap();
            let dir = pull_test_snapshot(temp.path());
            let path = dir.join(MANIFEST_FILE);
            let mut value: serde_json::Value =
                serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            value["revision"] = serde_json::Value::String("f".repeat(40));
            fs::write(&path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();

            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("identity does not match"), "{error}");
        }

        #[test]
        fn a_manifest_blake3_mismatch_is_refused() {
            let temp = tempfile::tempdir().unwrap();
            let dir = pull_test_snapshot(temp.path());
            let path = dir.join(MANIFEST_FILE);
            let mut value: serde_json::Value =
                serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            value["files"][0]["blake3"] = serde_json::Value::String("0".repeat(64));
            fs::write(&path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();

            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("BLAKE3 verification"), "{error}");
        }

        #[test]
        fn missing_unexpected_and_non_regular_files_are_refused() {
            let temp = tempfile::tempdir().unwrap();
            let dir = pull_test_snapshot(temp.path());
            fs::create_dir(dir.join("nested")).unwrap();
            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("not a regular file"), "{error}");
            fs::remove_dir(dir.join("nested")).unwrap();
            fs::write(dir.join("unexpected"), b"x").unwrap();
            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("unexpected file"), "{error}");
            fs::remove_file(dir.join("unexpected")).unwrap();
            fs::remove_file(dir.join("tokenizer.json")).unwrap();
            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("missing tokenizer.json"), "{error}");
        }

        #[test]
        fn a_legacy_flat_cache_is_rejected_with_a_repull_instruction() {
            let temp = tempfile::tempdir().unwrap();
            let legacy = temp.path().join(TEST_SPEC.name);
            fs::create_dir_all(&legacy).unwrap();
            fs::write(legacy.join("model.safetensors"), TEST_WEIGHTS).unwrap();

            let error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(error.contains("pre-2.1 layout"), "{error}");
            assert!(error.contains("citadeldb-mcp pull test-model"), "{error}");
            assert!(error.contains("--model-dir"), "{error}");
        }

        #[test]
        fn a_missing_snapshot_names_the_matching_bring_your_own_flag() {
            let temp = tempfile::tempdir().unwrap();
            let embedder_error = load_snapshot(temp.path(), &TEST_SPEC).unwrap_err();
            assert!(embedder_error.contains("--model-dir"), "{embedder_error}");

            let reranker = reranker_snapshot("ms-marco-minilm").unwrap();
            let reranker_error = load_snapshot(temp.path(), reranker).unwrap_err();
            assert!(
                reranker_error.contains("--reranker-dir"),
                "{reranker_error}"
            );
        }
    }
}

#[cfg(feature = "hub")]
pub(super) fn load_snapshot(
    models_root: &std::path::Path,
    spec: &SnapshotSpec,
) -> Result<ModelArtifacts, String> {
    hub::load_snapshot(models_root, spec)
}

#[cfg(feature = "hub")]
pub(super) fn pull_snapshot(
    models_root: &std::path::Path,
    spec: &SnapshotSpec,
) -> Result<PathBuf, PullError> {
    hub::pull_snapshot(models_root, spec)
}

#[cfg(feature = "hub")]
pub(super) use hub::{saved_bytes, snapshot_present, total_bytes, PullError};
