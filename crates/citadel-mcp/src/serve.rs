//! Serve a citadel memory region over MCP: open db, attach region, run stdio
//! loop.

use std::path::Path;
use std::sync::Arc;

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_mem::{Embedder, EmbeddingMetric, MemoryEngine, MockEmbedder};
use zeroize::Zeroizing;

use crate::holder::{Holding, Listening, Terms};

/// Default mock dimension when the region has no persisted identity.
const DEFAULT_MOCK_DIM: usize = 256;

/// Resolved configuration for serving one region.
#[derive(Debug)]
pub struct ServeConfig {
    pub db: String,
    pub region: String,
    pub encrypted: bool,
    /// Permit MCP calls that erase immutable atoms or the entire configured region.
    /// Safe by default: ordinary selective forgetting remains available when this is false.
    pub allow_protected_memory_erasure: bool,
    /// Tool-call token-bucket refill rate. Capacity is `min(rate, 20)`, so the
    /// default 120/minute permits a bounded burst of 20 and then refills at 2/s.
    pub tool_rate_limit_per_minute: u32,
    pub embedder: String,
    pub model_dir: Option<String>,
    pub models_dir: Option<String>,
    pub reranker: Option<String>,
    pub reranker_dir: Option<String>,
    /// Where the embedder and the reranker run: `cpu` when unset, else `auto`,
    /// `cuda[:N]` or `vulkan[:N]`.
    pub device: Option<String>,
    /// The embedder's arithmetic: `float` when unset, else `quantized`.
    pub precision: Option<String>,
}

#[derive(Debug)]
struct ModelSelection<'a> {
    embedder: &'a str,
    #[cfg(feature = "kodama-embed")]
    reranker: Option<&'a str>,
    #[cfg(feature = "kodama-embed")]
    device: citadel_mem::Device,
    #[cfg(feature = "kodama-embed")]
    precision: citadel_mem::Precision,
}

fn validate_serve_config(config: &ServeConfig) -> Result<ModelSelection<'_>, String> {
    if config.db.trim().is_empty() {
        return Err("--db needs a non-empty path".to_string());
    }
    if config.region.trim().is_empty() {
        return Err("--region needs a non-empty name".to_string());
    }
    if config.tool_rate_limit_per_minute == 0 {
        return Err("--tool-rate-limit must be a positive integer".to_string());
    }
    let embedder = config.embedder.trim();
    if embedder.is_empty() {
        return Err("--embedder needs a non-empty name".to_string());
    }
    for (flag, value) in [
        ("--model-dir", config.model_dir.as_deref()),
        ("--models-dir", config.models_dir.as_deref()),
        ("--reranker-dir", config.reranker_dir.as_deref()),
    ] {
        if value.is_some_and(|value| value.trim().is_empty()) {
            return Err(format!("{flag} needs a non-empty path"));
        }
    }
    let reranker = config.reranker.as_deref().map(str::trim);
    if reranker == Some("") {
        return Err("--reranker needs a non-empty name".to_string());
    }

    #[cfg(not(feature = "kodama-embed"))]
    if config.model_dir.is_some()
        || reranker.is_some()
        || config.reranker_dir.is_some()
        || config.device.is_some()
        || config.precision.is_some()
    {
        return Err(
            "--model-dir, --reranker, --reranker-dir, --device, and --precision need a build \
             with --features kodama-embed (semantic embeddings + reranking)"
                .to_string(),
        );
    }
    #[cfg(not(feature = "hub"))]
    if config.models_dir.is_some() {
        return Err(
            "--models-dir needs a build with --features hub (model download support)".to_string(),
        );
    }

    validate_embedder_name(embedder)?;
    #[cfg(feature = "kodama-embed")]
    if let Some(name) = reranker {
        reranker_spec(name).ok_or_else(|| unknown_reranker(name))?;
    }
    if config.reranker_dir.is_some() && reranker.is_none() {
        return Err("--reranker-dir requires --reranker".to_string());
    }
    if config.model_dir.is_some() && embedder == "mock" {
        return Err("--model-dir has no effect with --embedder mock".to_string());
    }
    #[cfg(all(feature = "kodama-embed", not(feature = "hub")))]
    if embedder != "mock" && config.model_dir.is_none() {
        return Err(format!(
            "embedder '{embedder}' requires --model-dir (this build has no `hub` download \
             support)"
        ));
    }
    #[cfg(all(feature = "kodama-embed", not(feature = "hub")))]
    if let Some(name) = reranker.filter(|_| config.reranker_dir.is_none()) {
        return Err(format!(
            "reranker '{name}' requires --reranker-dir (this build has no `hub` download \
             support)"
        ));
    }
    #[cfg(feature = "hub")]
    if config.models_dir.is_some()
        && !((embedder != "mock" && config.model_dir.is_none())
            || (reranker.is_some() && config.reranker_dir.is_none()))
    {
        return Err("--models-dir has no model or reranker to resolve".to_string());
    }
    #[cfg(feature = "kodama-embed")]
    let (device, precision) = model_runtime(config, embedder, reranker)?;

    Ok(ModelSelection {
        embedder,
        #[cfg(feature = "kodama-embed")]
        reranker,
        #[cfg(feature = "kodama-embed")]
        device,
        #[cfg(feature = "kodama-embed")]
        precision,
    })
}

/// Where the models run and how the embedder computes, from `--device` and `--precision`.
#[cfg(feature = "kodama-embed")]
fn model_runtime(
    config: &ServeConfig,
    embedder: &str,
    reranker: Option<&str>,
) -> Result<(citadel_mem::Device, citadel_mem::Precision), String> {
    if config.device.is_some() && embedder == "mock" && reranker.is_none() {
        return Err("--device has no model to run with --embedder mock".to_string());
    }
    if config.precision.is_some() && embedder == "mock" {
        return Err("--precision has no effect with --embedder mock".to_string());
    }
    let device = config
        .device
        .as_deref()
        .map(|name| name.trim().parse())
        .transpose()
        .map_err(|error: citadel_mem::MemError| format!("--device: {error}"))?
        .unwrap_or_default();
    let precision = config
        .precision
        .as_deref()
        .map(|name| name.trim().parse())
        .transpose()
        .map_err(|error: citadel_mem::MemError| format!("--precision: {error}"))?
        .unwrap_or_default();
    Ok((device, precision))
}

/// Open (or create) the database, attach the region, and run the MCP stdio
/// loop. The passphrase is read from `CITADEL_KEY`. Blocks until the client
/// closes stdin.
pub fn serve_with_config(config: &ServeConfig) -> Result<(), String> {
    let selection = validate_serve_config(config)?;
    let key = Zeroizing::new(
        std::env::var("CITADEL_KEY")
            .map_err(|_| "set CITADEL_KEY to the database passphrase".to_string())?,
    );
    if key.is_empty() {
        return Err("CITADEL_KEY must not be empty".to_string());
    }
    serve(config, &selection, key)
}

/// Serve `config` under the passphrase `key` until the client closes stdin.
fn serve(
    config: &ServeConfig,
    selection: &ModelSelection<'_>,
    key: Zeroizing<String>,
) -> Result<(), String> {
    let terms = config.terms();
    match hold(config, selection, &key, &terms)? {
        Some(holding) => {
            drop(key);
            let served = crate::server::serve_stdio_with_policy(
                Arc::clone(&holding.mem),
                &config.region,
                config.allow_protected_memory_erasure,
                config.tool_rate_limit_per_minute,
            );
            holding.leave();
            served.map_err(|e| format!("serve: {e}"))
        }
        None => crate::relay::run(&config.db, key.as_bytes(), &terms, &|| {
            hold(config, selection, &key, &terms)
        }),
    }
}

/// `None` when another process holds the vault.
fn open_existing(config: &ServeConfig, key: &[u8]) -> Result<Option<citadel::Database>, String> {
    match database_builder(config, key).open() {
        Ok(database) => Ok(Some(database)),
        Err(citadel::Error::DatabaseLocked) => Ok(None),
        Err(e) => Err(format!("open database {}: {e}", config.db)),
    }
}

/// Open or create the vault, attach the region and share it with later processes; `None`
/// when another process holds the vault.
fn hold(
    config: &ServeConfig,
    selection: &ModelSelection<'_>,
    key: &Zeroizing<String>,
    terms: &Terms,
) -> Result<Option<Holding>, String> {
    let embedder_name = selection.embedder;

    // Authenticate an existing vault before loading potentially large models. For a
    // new path the order is reversed, so a bad model can never leave a vault artifact.
    let mut listening = None;
    let existing_database = if Path::new(&config.db).exists() {
        let Some(database) = open_existing(config, key.as_bytes())? else {
            return Ok(None);
        };
        listening = Some(Listening::open(&config.db, key.as_bytes(), &database)?);
        Some(database)
    } else {
        None
    };

    let embedder = if embedder_name == "mock" {
        None
    } else {
        Some(build_real_embedder(selection, config)?)
    };
    #[cfg(feature = "kodama-embed")]
    let reranker = selection
        .reranker
        .map(|name| build_reranker(name, selection.device, config).map(|reranker| (name, reranker)))
        .transpose()?;
    let db = match existing_database {
        Some(database) => database,
        None => {
            // The models are loaded: a folder made now cannot be left behind by a bad model.
            if let Some(folder) = Path::new(&config.db)
                .parent()
                .filter(|folder| !folder.as_os_str().is_empty())
            {
                std::fs::create_dir_all(folder)
                    .map_err(|e| format!("create {}: {e}", folder.display()))?;
            }
            match database_builder(config, key.as_bytes()).create() {
                Ok(database) => database,
                // Another process created the vault while this one loaded its models.
                Err(_) if Path::new(&config.db).exists() => {
                    let Some(database) = open_existing(config, key.as_bytes())? else {
                        return Ok(None);
                    };
                    database
                }
                Err(e) => return Err(format!("open database {}: {e}", config.db)),
            }
        }
    };
    let listening = match listening {
        Some(listening) => listening,
        None => Listening::open(&config.db, key.as_bytes(), &db)?,
    };

    let mem = MemoryEngine::open(Arc::new(db)).map_err(|e| format!("open memory engine: {e}"))?;
    let embedder = match embedder {
        Some(embedder) => embedder,
        None => build_mock_embedder(&mem, &config.region)?,
    };

    if config.encrypted {
        mem.create_encrypted_region(&config.region, embedder)
            .map_err(|e| format!("attach encrypted region '{}': {e}", config.region))?;
    } else {
        mem.create_region(&config.region, embedder)
            .map_err(|e| format!("attach region '{}': {e}", config.region))?;
    }

    eprintln!(
        "citadeldb-mcp: serving region '{}' ({}, embedder={}) from {} (MCP stdio)",
        config.region,
        if config.encrypted {
            "encrypted"
        } else {
            "plaintext"
        },
        embedder_name,
        config.db
    );
    #[cfg(feature = "kodama-embed")]
    if let Some((name, reranker)) = reranker {
        use citadel_mem::RerankStrategy;
        mem.set_reranker(reranker, RerankStrategy::default());
        eprintln!("citadeldb-mcp: reranker={name} (rrf)");
    }
    Ok(Some(listening.serve(Arc::new(mem), terms.clone())))
}

impl ServeConfig {
    /// The options every process serving one vault must share, named as their flags.
    fn terms(&self) -> Terms {
        Terms {
            region: self.region.clone(),
            allow_protected_memory_erasure: self.allow_protected_memory_erasure,
            tool_rate_limit_per_minute: self.tool_rate_limit_per_minute,
            line: serde_json::json!({
                "--region": self.region,
                "--region-mode": if self.encrypted { "encrypted" } else { "plaintext" },
                "--allow-protected-memory-erasure": self.allow_protected_memory_erasure,
                "--tool-rate-limit": self.tool_rate_limit_per_minute,
                "--embedder": self.embedder.trim(),
                "--reranker": self.reranker.as_deref().map(str::trim),
                "--precision": self.precision.as_deref().map_or("float", str::trim),
                "version": env!("CARGO_PKG_VERSION"),
            })
            .to_string(),
        }
    }
}

fn database_builder(config: &ServeConfig, key: &[u8]) -> DatabaseBuilder {
    let mut builder = DatabaseBuilder::new(&config.db)
        .passphrase(key)
        .argon2_profile(Argon2Profile::Iot);
    if config.encrypted {
        builder = builder.enable_region_keys(true);
    }
    builder
}

/// Dispatch the `pull` and `managed` subcommands, otherwise serve a region over stdio.
pub fn run(argv: &[String]) -> Result<(), String> {
    match argv.first().map(String::as_str) {
        Some("pull") => run_pull(&argv[1..]),
        Some("managed") => run_managed(&argv[1..]),
        _ => serve_with_config(&parse_serve_config(argv)?),
    }
}

/// `managed`: serve the vault that a plugin's options name, on the recommended models.
#[cfg(feature = "hub")]
fn run_managed(argv: &[String]) -> Result<(), String> {
    if let Some(argument) = argv.first() {
        return Err(format!("unknown managed argument: {argument}"));
    }
    // Anthropic's plugin directory accepts an option only under `CLAUDE_PLUGIN_OPTION_<KEY>`.
    let key = Zeroizing::new(std::env::var("CLAUDE_PLUGIN_OPTION_PASSPHRASE").unwrap_or_default());
    if key.is_empty() {
        return Err("set the plugin's passphrase (CLAUDE_PLUGIN_OPTION_PASSPHRASE)".to_string());
    }
    let folder = match std::env::var_os("CLAUDE_PLUGIN_OPTION_FOLDER") {
        Some(folder) if !os_string_is_blank(&folder) => std::path::PathBuf::from(folder),
        _ => citadel_home()
            .ok_or(
                "cannot locate the home folder: set the plugin's memory folder \
                 (CLAUDE_PLUGIN_OPTION_FOLDER)",
            )?
            .join("memory"),
    };
    let db = folder.join("memory.cdl").display().to_string();
    let config = parse_serve_config(&[
        "--db".to_string(),
        db,
        "--embedder".to_string(),
        "e5-large".to_string(),
        "--reranker".to_string(),
        "ms-marco-minilm".to_string(),
    ])?;
    let selection = validate_serve_config(&config)?;
    let models = resolve_models_dir(None)?;
    let missing = missing_models(&models, &selection)?;
    if missing.is_empty() {
        return serve(&config, &selection, key);
    }
    if Path::new(&config.db).exists() {
        match open_existing(&config, key.as_bytes())? {
            // The passphrase is right: only now is a download worth starting.
            Some(vault) => drop(vault),
            // The session that holds the vault has the models in memory.
            None => return serve(&config, &selection, key),
        }
    }
    eprintln!("citadeldb-mcp: downloading the models; the client is answered meanwhile");
    let preparation = download(models, missing);
    let terms = config.terms();
    crate::relay::run_preparing(
        &config.db,
        key.as_bytes(),
        &terms,
        &|| hold(&config, &selection, &key, &terms),
        &preparation,
    )
}

/// The selected models that are not in the cache.
#[cfg(feature = "hub")]
fn missing_models(
    models: &Path,
    selection: &ModelSelection<'_>,
) -> Result<Vec<&'static crate::model_cache::SnapshotSpec>, String> {
    let embedder = model_spec(selection.embedder).map(|(_, snapshot)| snapshot);
    let reranker = selection.reranker.and_then(reranker_spec);
    let mut missing = Vec::new();
    for snapshot in embedder.into_iter().chain(reranker) {
        if !crate::model_cache::snapshot_present(models, snapshot)? {
            missing.push(snapshot);
        }
    }
    Ok(missing)
}

/// Pull `missing` into `models` in the background, attempt after attempt.
#[cfg(feature = "hub")]
fn download(
    models: std::path::PathBuf,
    missing: Vec<&'static crate::model_cache::SnapshotSpec>,
) -> Arc<crate::preparing::Preparation> {
    use crate::model_cache::{pull_snapshot, saved_bytes, total_bytes};

    let pull = {
        let (models, missing) = (models.clone(), missing.clone());
        move || {
            for snapshot in &missing {
                pull_snapshot(&models, snapshot)?;
            }
            Ok(())
        }
    };
    let progress = move || {
        missing.iter().fold((0, 0), |(saved, total), snapshot| {
            (
                saved + saved_bytes(&models, snapshot),
                total + total_bytes(snapshot),
            )
        })
    };
    crate::preparing::Preparation::start(pull, progress)
}

#[cfg(not(feature = "hub"))]
fn run_managed(_argv: &[String]) -> Result<(), String> {
    Err("`managed` needs a build with --features hub (model download support)".to_string())
}

/// Parse serve argv into a [`ServeConfig`].
fn parse_serve_config(argv: &[String]) -> Result<ServeConfig, String> {
    let mut db = None;
    let mut region = String::from("default");
    let mut encrypted = true;
    let mut allow_protected_memory_erasure = false;
    let mut tool_rate_limit_per_minute = crate::server::DEFAULT_TOOL_RATE_LIMIT_PER_MINUTE;
    let mut embedder = None;
    #[cfg(feature = "kodama-embed")]
    let mut model_dir = None;
    #[cfg(not(feature = "kodama-embed"))]
    let model_dir = None;
    #[cfg(feature = "hub")]
    let mut models_dir = None;
    #[cfg(not(feature = "hub"))]
    let models_dir = None;
    #[cfg(feature = "kodama-embed")]
    let mut reranker = None;
    #[cfg(not(feature = "kodama-embed"))]
    let reranker = None;
    #[cfg(feature = "kodama-embed")]
    let mut reranker_dir = None;
    #[cfg(not(feature = "kodama-embed"))]
    let reranker_dir = None;
    #[cfg(feature = "kodama-embed")]
    let mut device = None;
    #[cfg(not(feature = "kodama-embed"))]
    let device = None;
    #[cfg(feature = "kodama-embed")]
    let mut precision = None;
    #[cfg(not(feature = "kodama-embed"))]
    let precision = None;
    let mut it = argv.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--db" => db = Some(it.next().ok_or("--db needs a path")?.clone()),
            "--region" => region = it.next().ok_or("--region needs a name")?.clone(),
            "--region-mode" => {
                encrypted = match it.next().map(String::as_str) {
                    Some("encrypted") => true,
                    Some("plaintext") => false,
                    other => {
                        return Err(format!(
                            "--region-mode must be encrypted|plaintext, got {}",
                            other.unwrap_or("(nothing)")
                        ))
                    }
                };
            }
            "--allow-protected-memory-erasure" => allow_protected_memory_erasure = true,
            "--tool-rate-limit" => {
                let value = it
                    .next()
                    .ok_or("--tool-rate-limit needs calls per minute")?;
                tool_rate_limit_per_minute = value
                    .parse::<u32>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or("--tool-rate-limit must be a positive integer")?;
            }
            "--embedder" => embedder = Some(it.next().ok_or("--embedder needs a name")?.clone()),
            #[cfg(feature = "kodama-embed")]
            "--model-dir" => {
                model_dir = Some(it.next().ok_or("--model-dir needs a path")?.clone())
            }
            #[cfg(feature = "hub")]
            "--models-dir" => {
                models_dir = Some(it.next().ok_or("--models-dir needs a path")?.clone())
            }
            #[cfg(feature = "kodama-embed")]
            "--reranker" => {
                reranker = Some(it.next().ok_or("--reranker needs a name")?.clone())
            }
            #[cfg(feature = "kodama-embed")]
            "--reranker-dir" => {
                reranker_dir = Some(it.next().ok_or("--reranker-dir needs a path")?.clone())
            }
            #[cfg(feature = "kodama-embed")]
            "--device" => device = Some(it.next().ok_or("--device needs a name")?.clone()),
            #[cfg(feature = "kodama-embed")]
            "--precision" => {
                precision = Some(it.next().ok_or("--precision needs a name")?.clone())
            }
            #[cfg(not(feature = "kodama-embed"))]
            "--model-dir" | "--reranker" | "--reranker-dir" | "--device" | "--precision" => {
                return Err(format!(
                    "{arg} needs a build with --features kodama-embed (semantic embeddings + reranking)"
                ))
            }
            #[cfg(not(feature = "hub"))]
            "--models-dir" => {
                return Err(format!(
                    "{arg} needs a build with --features hub (model download support)"
                ))
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    let db = db.ok_or("--db <path> is required")?;
    let embedder = embedder.ok_or(
        "--embedder <name> is required; choose a semantic model or pass \
         --embedder mock explicitly for keyword-only recall",
    )?;
    let embedder = embedder.trim();
    if embedder.is_empty() {
        return Err("--embedder needs a non-empty name".to_string());
    }
    Ok(ServeConfig {
        db,
        region,
        encrypted,
        allow_protected_memory_erasure,
        tool_rate_limit_per_minute,
        embedder: embedder.to_string(),
        model_dir,
        models_dir,
        reranker,
        reranker_dir,
        device,
        precision,
    })
}

/// `pull <model> [--models-dir <dir>]`: explicitly download a public model.
#[cfg(feature = "hub")]
fn run_pull(argv: &[String]) -> Result<(), String> {
    let mut model = None;
    let mut models_dir = None;
    let mut it = argv.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--models-dir" => {
                models_dir = Some(it.next().ok_or("--models-dir needs a path")?.clone())
            }
            name if !name.starts_with("--") && model.is_none() => model = Some(name.to_string()),
            other => return Err(format!("unknown pull argument: {other}")),
        }
    }
    let name = model.ok_or(
        "usage: pull \
         <e5-large|e5-large-v2|bge-small|bge-base|bge-large|minilm|ms-marco-minilm> [--models-dir <dir>]",
    )?;
    pull_model(&name, models_dir.as_deref())
}

#[cfg(not(feature = "hub"))]
fn run_pull(_argv: &[String]) -> Result<(), String> {
    Err("`pull` needs a build with --features hub (model download support)".to_string())
}

fn build_mock_embedder(mem: &MemoryEngine, region: &str) -> Result<Arc<dyn Embedder>, String> {
    let identity = mem
        .stored_region_identity(region)
        .map_err(|e| format!("inspect region '{region}': {e}"))?;
    let (dim, metric) = identity.map_or((DEFAULT_MOCK_DIM, EmbeddingMetric::Cosine), |identity| {
        (usize::from(identity.dim()), identity.metric())
    });
    eprintln!(
        "citadeldb-mcp: WARNING mock embedder (dim={dim}, metric={metric:?}) - keyword-only \
         recall, not semantic. \
         For semantic recall run `citadeldb-mcp pull e5-large`, then restart with \
         --embedder e5-large (or pass --model-dir to a local model)."
    );
    Ok(Arc::new(MockEmbedder::with_metric(dim, metric)))
}

fn validate_embedder_name(name: &str) -> Result<(), String> {
    if name == "mock" {
        return Ok(());
    }
    #[cfg(feature = "kodama-embed")]
    {
        model_spec(name)
            .map(|_| ())
            .ok_or_else(|| unknown_embedder(name))
    }
    #[cfg(not(feature = "kodama-embed"))]
    {
        Err(format!(
            "embedder '{name}' needs a build with --features kodama-embed (or `hub` for \
             downloads); this binary has only the mock embedder"
        ))
    }
}

/// Error for an `--embedder`/`pull` name that is not in the catalog.
#[cfg(feature = "kodama-embed")]
fn unknown_embedder(name: &str) -> String {
    format!(
        "unknown embedder '{name}' (mock|e5-large|e5-large-v2|bge-small|bge-base|bge-large|minilm)"
    )
}

/// Built-in model catalog: CLI name -> inference config + pinned Hub snapshot.
#[cfg(feature = "kodama-embed")]
fn model_spec(
    name: &str,
) -> Option<(
    citadel_mem::KodamaEmbedderConfig,
    &'static crate::model_cache::SnapshotSpec,
)> {
    let snapshot = crate::model_cache::embedder_snapshot(name)?;
    Some((name.parse().ok()?, snapshot))
}

/// Built-in cross-encoder reranker catalog.
#[cfg(feature = "kodama-embed")]
fn reranker_spec(name: &str) -> Option<&'static crate::model_cache::SnapshotSpec> {
    crate::model_cache::reranker_snapshot(name)
}

/// Error for a `--reranker`/`pull` name that is not a known reranker.
#[cfg(feature = "kodama-embed")]
fn unknown_reranker(name: &str) -> String {
    format!("unknown reranker '{name}' (ms-marco-minilm)")
}

/// Load a real model from `--model-dir` or the `pull` cache; never downloads.
#[cfg(feature = "hub")]
fn build_real_embedder(
    selection: &ModelSelection<'_>,
    config: &ServeConfig,
) -> Result<Arc<dyn Embedder>, String> {
    use citadel_mem::KodamaEmbedder;
    let name = selection.embedder;
    let (cfg, snapshot) = model_spec(name).ok_or_else(|| unknown_embedder(name))?;
    let cfg = cfg
        .with_device(selection.device)
        .with_precision(selection.precision);
    let embedder = if let Some(dir) = &config.model_dir {
        KodamaEmbedder::from_dir(dir, cfg)
            .map_err(|e| format!("load embedder '{name}' from {dir}: {e}"))?
    } else {
        let root = resolve_models_dir(config.models_dir.as_deref())?;
        let crate::model_cache::ModelArtifacts {
            config,
            tokenizer,
            weights,
            dir,
        } = crate::model_cache::load_snapshot(&root, snapshot)?;
        KodamaEmbedder::from_files(&config, &tokenizer, &weights, cfg)
            .map_err(|e| format!("load embedder '{name}' from {}: {e}", dir.display()))?
    };
    eprintln!(
        "citadeldb-mcp: embedder '{name}' runs on {}",
        embedder.device_name()
    );
    Ok(Arc::new(embedder))
}

/// Without `hub` there is no download cache, so a real model must come from
/// `--model-dir`.
#[cfg(all(feature = "kodama-embed", not(feature = "hub")))]
fn build_real_embedder(
    selection: &ModelSelection<'_>,
    config: &ServeConfig,
) -> Result<Arc<dyn Embedder>, String> {
    use citadel_mem::KodamaEmbedder;
    let name = selection.embedder;
    let (cfg, _snapshot) = model_spec(name).ok_or_else(|| unknown_embedder(name))?;
    let cfg = cfg
        .with_device(selection.device)
        .with_precision(selection.precision);
    let dir = config.model_dir.as_deref().ok_or_else(|| {
        format!("embedder '{name}' requires --model-dir (this build has no `hub` download support)")
    })?;
    let embedder = KodamaEmbedder::from_dir(dir, cfg)
        .map_err(|e| format!("load embedder '{name}' from {dir}: {e}"))?;
    eprintln!(
        "citadeldb-mcp: embedder '{name}' runs on {}",
        embedder.device_name()
    );
    Ok(Arc::new(embedder))
}

/// No KodamaEmbed engine compiled in: only the mock embedder exists.
#[cfg(not(feature = "kodama-embed"))]
fn build_real_embedder(
    selection: &ModelSelection<'_>,
    _config: &ServeConfig,
) -> Result<Arc<dyn Embedder>, String> {
    let name = selection.embedder;
    Err(format!(
        "embedder '{name}' needs a build with --features kodama-embed (or `hub` for downloads); \
         this binary has only the mock embedder"
    ))
}

/// Load reranker `name` from `--reranker-dir` or the `pull` cache; never
/// downloads.
#[cfg(feature = "hub")]
fn build_reranker(
    name: &str,
    device: citadel_mem::Device,
    config: &ServeConfig,
) -> Result<Arc<dyn citadel_mem::Reranker>, String> {
    use citadel_mem::{CrossEncoder, CrossEncoderConfig};
    let snapshot = reranker_spec(name).ok_or_else(|| unknown_reranker(name))?;
    let cfg = CrossEncoderConfig::ms_marco_minilm_l6().with_device(device);
    let reranker = if let Some(dir) = &config.reranker_dir {
        CrossEncoder::from_dir(dir, cfg)
            .map_err(|e| format!("load reranker '{name}' from {dir}: {e}"))?
    } else {
        let root = resolve_models_dir(config.models_dir.as_deref())?;
        let crate::model_cache::ModelArtifacts {
            config,
            tokenizer,
            weights,
            dir,
        } = crate::model_cache::load_snapshot(&root, snapshot)?;
        CrossEncoder::from_files(&config, &tokenizer, &weights, cfg)
            .map_err(|e| format!("load reranker '{name}' from {}: {e}", dir.display()))?
    };
    eprintln!(
        "citadeldb-mcp: reranker '{name}' runs on {}",
        reranker.device_name()
    );
    Ok(Arc::new(reranker))
}

/// Without `hub` there is no download cache, so a reranker must come from
/// `--reranker-dir`.
#[cfg(all(feature = "kodama-embed", not(feature = "hub")))]
fn build_reranker(
    name: &str,
    device: citadel_mem::Device,
    config: &ServeConfig,
) -> Result<Arc<dyn citadel_mem::Reranker>, String> {
    use citadel_mem::{CrossEncoder, CrossEncoderConfig};
    reranker_spec(name).ok_or_else(|| unknown_reranker(name))?;
    let dir = config.reranker_dir.as_deref().ok_or_else(|| {
        format!(
            "reranker '{name}' requires --reranker-dir (this build has no `hub` download support)"
        )
    })?;
    let cfg = CrossEncoderConfig::ms_marco_minilm_l6().with_device(device);
    let reranker = CrossEncoder::from_dir(dir, cfg)
        .map_err(|e| format!("load reranker '{name}' from {dir}: {e}"))?;
    eprintln!(
        "citadeldb-mcp: reranker '{name}' runs on {}",
        reranker.device_name()
    );
    Ok(Arc::new(reranker))
}

/// Directory holding `pull`ed models: `--models-dir`, else
/// `$CITADEL_MODELS_DIR`, else `<home>/.citadel/models`.
#[cfg(feature = "hub")]
fn resolve_models_dir(override_dir: Option<&str>) -> Result<std::path::PathBuf, String> {
    use std::path::PathBuf;

    if let Some(dir) = override_dir {
        if dir.trim().is_empty() {
            return Err("--models-dir needs a non-empty path".to_string());
        }
        return Ok(PathBuf::from(dir));
    }
    if let Some(dir) = std::env::var_os("CITADEL_MODELS_DIR") {
        if os_string_is_blank(&dir) {
            return Err("CITADEL_MODELS_DIR must not be empty".to_string());
        }
        return Ok(PathBuf::from(dir));
    }
    citadel_home()
        .map(|home| home.join("models"))
        .ok_or_else(|| {
            "cannot locate home directory - set CITADEL_MODELS_DIR or pass --models-dir".to_string()
        })
}

/// `.citadel` in the user's home folder: where the models and a plugin's memory go by default.
#[cfg(feature = "hub")]
fn citadel_home() -> Option<std::path::PathBuf> {
    let home = ["USERPROFILE", "HOME"]
        .into_iter()
        .filter_map(std::env::var_os)
        .find(|value| !os_string_is_blank(value))?;
    Some(std::path::PathBuf::from(home).join(".citadel"))
}

#[cfg(feature = "hub")]
fn os_string_is_blank(value: &std::ffi::OsStr) -> bool {
    value.is_empty() || value.to_str().is_some_and(|value| value.trim().is_empty())
}

/// Error for a `pull` name that is neither a known embedder nor reranker.
#[cfg(feature = "hub")]
fn unknown_pullable(name: &str) -> String {
    format!(
        "unknown model '{name}' (embedders: e5-large|e5-large-v2|bge-small|bge-base|bge-large|minilm; \
         rerankers: ms-marco-minilm)"
    )
}

/// Download a public model (embedder or reranker) into the cache; never
/// implicit.
#[cfg(feature = "hub")]
pub fn pull_model(name: &str, models_dir: Option<&str>) -> Result<(), String> {
    let snapshot = model_spec(name)
        .map(|(_, snapshot)| snapshot)
        .or_else(|| reranker_spec(name))
        .ok_or_else(|| unknown_pullable(name))?;
    let root = resolve_models_dir(models_dir)?;
    let dest =
        crate::model_cache::pull_snapshot(&root, snapshot).map_err(|error| error.to_string())?;
    eprintln!("citadeldb-mcp: pulled '{name}' to {}", dest.display());
    let flag = if reranker_spec(name).is_some() {
        "--reranker"
    } else {
        "--embedder"
    };
    eprintln!("citadeldb-mcp: serve it with `{flag} {name}`");
    Ok(())
}

#[cfg(test)]
mod tests {
    fn mock_config() -> super::ServeConfig {
        super::ServeConfig {
            db: "m.cdl".into(),
            region: "default".into(),
            encrypted: true,
            allow_protected_memory_erasure: false,
            tool_rate_limit_per_minute: crate::server::DEFAULT_TOOL_RATE_LIMIT_PER_MINUTE,
            embedder: "mock".into(),
            model_dir: None,
            models_dir: None,
            reranker: None,
            reranker_dir: None,
            device: None,
            precision: None,
        }
    }

    #[test]
    fn direct_config_rejects_options_that_would_be_ignored() {
        let mut config = mock_config();
        config.model_dir = Some("   ".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        assert!(error.contains("non-empty path"), "{error}");

        let mut config = mock_config();
        config.reranker_dir = Some("reranker".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        #[cfg(feature = "kodama-embed")]
        assert!(error.contains("requires --reranker"), "{error}");
        #[cfg(not(feature = "kodama-embed"))]
        assert!(error.contains("kodama-embed"), "{error}");

        let mut config = mock_config();
        config.model_dir = Some("model".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        #[cfg(feature = "kodama-embed")]
        assert!(error.contains("no effect"), "{error}");
        #[cfg(not(feature = "kodama-embed"))]
        assert!(error.contains("kodama-embed"), "{error}");

        #[cfg(feature = "hub")]
        {
            let mut config = mock_config();
            config.models_dir = Some("models".into());
            let error = super::validate_serve_config(&config).unwrap_err();
            assert!(error.contains("no model or reranker"), "{error}");
        }

        let mut config = mock_config();
        config.device = Some("cuda".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        #[cfg(feature = "kodama-embed")]
        assert!(error.contains("no model to run"), "{error}");
        #[cfg(not(feature = "kodama-embed"))]
        assert!(error.contains("kodama-embed"), "{error}");

        let mut config = mock_config();
        config.precision = Some("quantized".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        #[cfg(feature = "kodama-embed")]
        assert!(error.contains("no effect"), "{error}");
        #[cfg(not(feature = "kodama-embed"))]
        assert!(error.contains("kodama-embed"), "{error}");
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn direct_config_resolves_the_device_and_the_precision() {
        use citadel_mem::{Device, Precision};

        let mut config = mock_config();
        config.embedder = "e5-large".into();
        config.model_dir = Some("model".into());
        let selection = super::validate_serve_config(&config).unwrap();
        assert_eq!(
            (selection.device, selection.precision),
            (Device::Cpu, Precision::Float),
            "models run on the processor in floating point unless told otherwise"
        );

        config.device = Some("vulkan".into());
        config.precision = Some("quantized".into());
        let selection = super::validate_serve_config(&config).unwrap();
        assert_eq!(
            (selection.device, selection.precision),
            (Device::Vulkan(None), Precision::Quantized)
        );

        config.device = Some("gpu".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        assert!(error.contains("--device"), "{error}");

        config.device = None;
        config.precision = Some("int8".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        assert!(error.contains("--precision"), "{error}");
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn a_device_alone_serves_the_reranker_of_a_mock_embedder() {
        let mut config = mock_config();
        config.reranker = Some("ms-marco-minilm".into());
        config.reranker_dir = Some("reranker".into());
        config.device = Some("cuda:1".into());
        let selection = super::validate_serve_config(&config).unwrap();
        assert_eq!(selection.device, citadel_mem::Device::Cuda(1));
    }

    #[cfg(not(feature = "hub"))]
    #[test]
    fn direct_config_rejects_a_models_directory_without_hub() {
        let mut config = mock_config();
        config.models_dir = Some("models".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        assert!(error.contains("--features hub"), "{error}");
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn direct_config_validates_catalog_names_before_serving() {
        let mut config = mock_config();
        config.embedder = "not-a-model".into();
        let error = super::validate_serve_config(&config).unwrap_err();
        assert!(error.contains("unknown embedder"), "{error}");

        let mut config = mock_config();
        config.reranker = Some("not-a-reranker".into());
        let error = super::validate_serve_config(&config).unwrap_err();
        assert!(error.contains("unknown reranker"), "{error}");
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn model_spec_maps_known_names_and_rejects_unknown() {
        use super::model_spec;
        let expected = [
            ("e5-large", "e5-large", "intfloat/e5-large"),
            ("e5-large-v2", "e5-large-v2", "intfloat/e5-large-v2"),
            ("bge-small", "bge-small-en-v1.5", "BAAI/bge-small-en-v1.5"),
            ("bge-base", "bge-base-en-v1.5", "BAAI/bge-base-en-v1.5"),
            ("bge-large", "bge-large-en-v1.5", "BAAI/bge-large-en-v1.5"),
            (
                "minilm",
                "all-MiniLM-L6-v2",
                "sentence-transformers/all-MiniLM-L6-v2",
            ),
        ];
        for (name, model_id, repo) in expected {
            let (config, snapshot) = model_spec(name).unwrap();
            assert_eq!(
                config.model_id, model_id,
                "wrong inference config for {name}"
            );
            assert_eq!(snapshot.name, name, "wrong cache snapshot for {name}");
            assert_eq!(snapshot.repo, repo, "wrong repository for {name}");
        }
        assert!(model_spec("does-not-exist").is_none());
        assert!(
            model_spec("granite-r2").is_none(),
            "served a preset that has no pinned snapshot"
        );
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn reranker_spec_maps_known_name_and_rejects_unknown() {
        use super::reranker_spec;
        assert_eq!(
            reranker_spec("ms-marco-minilm").map(|snapshot| snapshot.repo),
            Some("cross-encoder/ms-marco-MiniLM-L-6-v2")
        );
        assert!(reranker_spec("does-not-exist").is_none());
    }

    #[cfg(feature = "hub")]
    #[test]
    fn resolve_models_dir_prefers_explicit_override() {
        use super::resolve_models_dir;
        let dir = resolve_models_dir(Some("/tmp/custom-models")).unwrap();
        assert_eq!(dir, std::path::PathBuf::from("/tmp/custom-models"));

        let error = resolve_models_dir(Some("   ")).unwrap_err();
        assert!(error.contains("non-empty path"), "{error}");
    }

    #[test]
    fn parse_serve_config_requires_an_embedder_and_preserves_other_defaults() {
        use super::parse_serve_config;
        let err = parse_serve_config(&["--db".into(), "m.cdl".into()]).unwrap_err();
        assert!(err.contains("--embedder <name> is required"), "{err}");

        let a = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--embedder".into(),
            "mock".into(),
        ])
        .unwrap();
        assert_eq!(a.db, "m.cdl");
        assert_eq!(a.region, "default");
        assert!(a.encrypted, "encrypted is the default");
        assert!(
            !a.allow_protected_memory_erasure,
            "protected-memory erasure is denied by default"
        );
        assert_eq!(
            a.tool_rate_limit_per_minute,
            crate::server::DEFAULT_TOOL_RATE_LIMIT_PER_MINUTE
        );
        assert_eq!(a.embedder, "mock");

        let err = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--embedder".into(),
            "   ".into(),
        ])
        .unwrap_err();
        assert!(err.contains("non-empty"), "{err}");

        let a = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--region".into(),
            "notes".into(),
            "--region-mode".into(),
            "plaintext".into(),
            "--embedder".into(),
            "bge-small".into(),
        ])
        .unwrap();
        assert_eq!(a.region, "notes");
        assert!(!a.encrypted);
        assert_eq!(a.embedder, "bge-small");

        let a = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--embedder".into(),
            "mock".into(),
            "--allow-protected-memory-erasure".into(),
        ])
        .unwrap();
        assert!(a.allow_protected_memory_erasure);

        let a = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--embedder".into(),
            "mock".into(),
            "--tool-rate-limit".into(),
            "60".into(),
        ])
        .unwrap();
        assert_eq!(a.tool_rate_limit_per_minute, 60);
        for invalid in ["0", "-1", "fast"] {
            let error = parse_serve_config(&[
                "--db".into(),
                "m.cdl".into(),
                "--embedder".into(),
                "mock".into(),
                "--tool-rate-limit".into(),
                invalid.into(),
            ])
            .unwrap_err();
            assert!(error.contains("positive integer"), "{error}");
        }

        assert!(parse_serve_config(&[]).is_err(), "--db is required");
        assert!(
            parse_serve_config(&["--bogus".into()]).is_err(),
            "unknown flag"
        );
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn parse_serve_config_accepts_reranker_flags() {
        use super::parse_serve_config;
        let a = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--embedder".into(),
            "mock".into(),
            "--reranker".into(),
            "ms-marco-minilm".into(),
            "--reranker-dir".into(),
            "/models/ce".into(),
        ])
        .unwrap();
        assert_eq!(a.reranker.as_deref(), Some("ms-marco-minilm"));
        assert_eq!(a.reranker_dir.as_deref(), Some("/models/ce"));
    }

    #[cfg(feature = "kodama-embed")]
    #[test]
    fn parse_serve_config_accepts_device_and_precision_flags() {
        use super::parse_serve_config;
        let a = parse_serve_config(&[
            "--db".into(),
            "m.cdl".into(),
            "--embedder".into(),
            "e5-large".into(),
            "--device".into(),
            "cuda:1".into(),
            "--precision".into(),
            "quantized".into(),
        ])
        .unwrap();
        assert_eq!(a.device.as_deref(), Some("cuda:1"));
        assert_eq!(a.precision.as_deref(), Some("quantized"));
    }

    #[cfg(not(feature = "kodama-embed"))]
    #[test]
    fn parse_serve_config_rejects_model_flags_with_feature_hint() {
        use super::parse_serve_config;
        for flag in [
            "--model-dir",
            "--reranker",
            "--reranker-dir",
            "--device",
            "--precision",
        ] {
            let err = parse_serve_config(&[
                "--db".into(),
                "m.cdl".into(),
                "--embedder".into(),
                "mock".into(),
                flag.into(),
                "value".into(),
            ])
            .unwrap_err();
            assert!(
                err.contains("kodama-embed"),
                "feature-aware message for {flag}, got: {err}"
            );
        }
    }
}
