//! Embedding and reranking models run by KodamaEmbed (feature `kodama-embed`).

use std::path::Path;
use std::str::FromStr;

use citadel_core::CancelToken;
pub use kodamaembed::ModelFile;
use kodamaembed::{Batch, ModelSpec, StreamError};

use crate::embed::{
    check_cancel, normalize_model_id_label, EmbedError, Embedder, EmbeddingMetric, Reranker,
};
use crate::error::MemError;

fn backend(e: impl std::fmt::Display) -> EmbedError {
    EmbedError::Backend(e.to_string())
}

/// A model directory's `config.json`, `tokenizer.json` and `model.safetensors`, in that order,
/// each hashed once as it is read.
fn read_model_dir(dir: &Path) -> Result<[ModelFile<'static>; 3], EmbedError> {
    let read = |name: &str| ModelFile::read(dir.join(name)).map_err(backend);
    Ok([
        read("config.json")?,
        read("tokenizer.json")?,
        read("model.safetensors")?,
    ])
}

/// Reject non-finite model output at the source; a NaN that reaches storage
/// otherwise surfaces as a distant index/quantizer panic.
fn ensure_finite(values: &[f32], model_id: &str) -> Result<(), EmbedError> {
    if values.iter().all(|v| v.is_finite()) {
        Ok(())
    } else {
        Err(EmbedError::Backend(format!(
            "{model_id}: model produced a non-finite output"
        )))
    }
}

#[cfg(test)]
std::thread_local! {
    static CANCEL_AFTER_TOKENIZATION: std::cell::RefCell<Option<CancelToken>> = const {
        std::cell::RefCell::new(None)
    };
    static CANCEL_AFTER_MODEL_FORWARD: std::cell::RefCell<Option<CancelToken>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(test)]
fn cancel_after_tokenization() {
    CANCEL_AFTER_TOKENIZATION.with(|slot| {
        if let Some(token) = slot.borrow_mut().take() {
            token.cancel();
        }
    });
}

#[cfg(test)]
fn cancel_after_model_forward() {
    CANCEL_AFTER_MODEL_FORWARD.with(|slot| {
        if let Some(token) = slot.borrow_mut().take() {
            token.cancel();
        }
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pooling {
    /// First-token (`[CLS]`) hidden state. Used by BGE and granite models.
    Cls,
    /// Attention-masked mean over tokens. Used by MiniLM and E5.
    Mean,
}

impl Pooling {
    fn engine(self) -> kodamaembed::Pooling {
        match self {
            Self::Cls => kodamaembed::Pooling::Cls,
            Self::Mean => kodamaembed::Pooling::Mean,
        }
    }
}

/// Where a model runs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Device {
    /// This machine's processor.
    #[default]
    Cpu,
    /// An NVIDIA GPU by CUDA ordinal, at compute capability 8.0 or newer.
    Cuda(usize),
    /// A Vulkan 1.3 GPU by adapter index; `None` takes the first discrete one.
    Vulkan(Option<usize>),
    /// CUDA GPU 0, else a discrete Vulkan GPU, else the processor; only a GPU that
    /// cannot run the model is passed over.
    Auto,
}

impl Device {
    fn engine(self) -> Result<kodamaembed::Device, EmbedError> {
        Ok(match self {
            Self::Cpu => kodamaembed::Device::Cpu,
            Self::Cuda(ordinal) => kodamaembed::Device::Cuda(ordinal),
            Self::Vulkan(Some(index)) => kodamaembed::Device::Vulkan(index),
            Self::Vulkan(None) => kodamaembed::Device::first_discrete_vulkan().map_err(backend)?,
            Self::Auto => kodamaembed::Device::Auto,
        })
    }
}

impl FromStr for Device {
    type Err = MemError;

    /// Reads `cpu`, `auto`, `cuda`, `cuda:N`, `vulkan` or `vulkan:N`.
    fn from_str(name: &str) -> Result<Self, MemError> {
        let invalid = || {
            MemError::Invalid(format!(
                "device must be auto, cpu, cuda, cuda:N, vulkan or vulkan:N, not {name:?}"
            ))
        };
        let (kind, index) = match name.split_once(':') {
            Some((kind, index)) => (kind, Some(index.parse().map_err(|_| invalid())?)),
            None => (name, None),
        };
        match (kind, index) {
            ("cpu", None) => Ok(Self::Cpu),
            ("auto", None) => Ok(Self::Auto),
            ("cuda", index) => Ok(Self::Cuda(index.unwrap_or(0))),
            ("vulkan", index) => Ok(Self::Vulkan(index)),
            _ => Err(invalid()),
        }
    }
}

/// How an embedder computes its vectors.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Precision {
    /// Floating point, on every device and for every model.
    #[default]
    Float,
    /// The INT8 preset of `intfloat/e5-large`: the same vectors on the processor and
    /// on CUDA. Other models are refused.
    Quantized,
}

impl Precision {
    fn engine(self) -> kodamaembed::Precision {
        match self {
            Self::Float => kodamaembed::Precision::Float,
            Self::Quantized => kodamaembed::Precision::Quantized,
        }
    }
}

impl FromStr for Precision {
    type Err = MemError;

    /// Reads `float` or `quantized`.
    fn from_str(name: &str) -> Result<Self, MemError> {
        match name {
            "float" => Ok(Self::Float),
            "quantized" => Ok(Self::Quantized),
            _ => Err(MemError::Invalid(format!(
                "precision must be float or quantized, not {name:?}"
            ))),
        }
    }
}

/// Settings for [`KodamaEmbedder::from_dir`] (`dim` comes from the model
/// config).
#[derive(Debug, Clone)]
pub struct KodamaEmbedderConfig {
    /// Human-readable label. The loaded embedder appends a content fingerprint
    /// to make its durable [`Embedder::model_id`] artifact-specific.
    pub model_id: String,
    pub metric: EmbeddingMetric,
    pub pooling: Pooling,
    /// Prepended to stored texts before encoding (e.g. E5's `"passage: "`).
    pub passage_prefix: Option<String>,
    /// Prepended to search queries before encoding (e.g. E5's `"query: "`).
    pub query_prefix: Option<String>,
    /// The tokens a text is truncated to, special tokens included.
    pub max_length: usize,
    pub device: Device,
    pub precision: Precision,
}

impl KodamaEmbedderConfig {
    /// A cosine model without prefixes, read up to 512 tokens on the processor in floating point.
    fn preset(model_id: &str, pooling: Pooling) -> Self {
        Self {
            model_id: model_id.into(),
            metric: EmbeddingMetric::Cosine,
            pooling,
            passage_prefix: None,
            query_prefix: None,
            max_length: 512,
            device: Device::Cpu,
            precision: Precision::Float,
        }
    }

    /// `BAAI/bge-small-en-v1.5` (384d, cosine, CLS pooling).
    pub fn bge_small() -> Self {
        Self::preset("bge-small-en-v1.5", Pooling::Cls)
    }

    /// `BAAI/bge-base-en-v1.5` (768d, cosine, CLS pooling).
    pub fn bge_base() -> Self {
        Self::preset("bge-base-en-v1.5", Pooling::Cls)
    }

    /// `BAAI/bge-large-en-v1.5` (1024d, cosine, CLS pooling).
    pub fn bge_large() -> Self {
        Self::preset("bge-large-en-v1.5", Pooling::Cls)
    }

    /// `sentence-transformers/all-MiniLM-L6-v2` (384d, cosine, mean pooling).
    pub fn minilm_l6() -> Self {
        Self {
            max_length: 256,
            ..Self::preset("all-MiniLM-L6-v2", Pooling::Mean)
        }
    }

    /// `intfloat/e5-large` (v1) - recommended (1024d, cosine, mean). E5 is
    /// asymmetric: stored texts MUST carry `"passage: "` and queries
    /// `"query: "`, or retrieval collapses.
    pub fn e5_large() -> Self {
        Self {
            passage_prefix: Some("passage: ".into()),
            query_prefix: Some("query: ".into()),
            ..Self::preset("e5-large", Pooling::Mean)
        }
    }

    /// `intfloat/e5-large-v2` - the later retrain, selectable but not the default.
    pub fn e5_large_v2() -> Self {
        Self {
            model_id: "e5-large-v2".into(),
            ..Self::e5_large()
        }
    }

    /// `ibm-granite/granite-embedding-english-r2` (768d, cosine, CLS, no
    /// prefixes - symmetric, 8192 tokens). ModernBERT + byte-BPE tokenizer: 0% UNK on
    /// symbol-dense text (Lean) where a BERT vocab maps math symbols to [UNK].
    pub fn granite_r2() -> Self {
        Self {
            max_length: 8192,
            ..Self::preset("granite-embedding-english-r2", Pooling::Cls)
        }
    }

    /// `Snowflake/snowflake-arctic-embed-l` / `-m-v1.5` (BERT, CLS). Retrieval
    /// needs the query instruction; documents carry no prefix.
    pub fn arctic() -> Self {
        Self {
            query_prefix: Some("Represent this sentence for searching relevant passages: ".into()),
            ..Self::preset("snowflake-arctic-embed", Pooling::Cls)
        }
    }

    /// `nomic-ai/modernbert-embed-base` (ModernBERT, mean pooling, 8192 tokens,
    /// asymmetric `search_query:` / `search_document:` prefixes).
    pub fn modernbert_embed() -> Self {
        Self {
            passage_prefix: Some("search_document: ".into()),
            query_prefix: Some("search_query: ".into()),
            max_length: 8192,
            ..Self::preset("modernbert-embed-base", Pooling::Mean)
        }
    }

    /// Runs the model on `device` instead of the processor.
    pub fn with_device(mut self, device: Device) -> Self {
        self.device = device;
        self
    }

    /// Computes in `precision` instead of floating point.
    pub fn with_precision(mut self, precision: Precision) -> Self {
        self.precision = precision;
        self
    }
}

impl FromStr for KodamaEmbedderConfig {
    type Err = MemError;

    /// Reads a preset name: `bge-small`, `bge-base`, `bge-large`, `minilm`, `e5-large`,
    /// `e5-large-v2`, `granite-r2`, `arctic` or `modernbert-embed`.
    fn from_str(name: &str) -> Result<Self, MemError> {
        match name {
            "bge-small" => Ok(Self::bge_small()),
            "bge-base" => Ok(Self::bge_base()),
            "bge-large" => Ok(Self::bge_large()),
            "minilm" => Ok(Self::minilm_l6()),
            "e5-large" => Ok(Self::e5_large()),
            "e5-large-v2" => Ok(Self::e5_large_v2()),
            "granite-r2" => Ok(Self::granite_r2()),
            "arctic" => Ok(Self::arctic()),
            "modernbert-embed" => Ok(Self::modernbert_embed()),
            _ => Err(MemError::Invalid(format!(
                "preset must be bge-small, bge-base, bge-large, minilm, e5-large, e5-large-v2, \
                 granite-r2, arctic or modernbert-embed, not {name:?}"
            ))),
        }
    }
}

/// `v1` freezes the fingerprint encoding. The pipeline revision is separate:
/// bump it when inference or preprocessing semantics can change for identical
/// artifacts and settings. The context and the scheme name date from the Candle
/// engine and are part of every stored identity, so they stay.
const FINGERPRINT_CONTEXT: &str = "CitadelDB Candle embedding pipeline identity v1";
const PIPELINE_REVISION: u64 = 1;

fn fingerprint_field(hasher: &mut blake3::Hasher, tag: u8, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).expect("fingerprint field length fits u64");
    hasher.update(&[tag]);
    hasher.update(&len.to_le_bytes());
    // The weights are over a gigabyte: every core hashes them, into the same digest.
    hasher.update_rayon(bytes);
}

fn fingerprint_optional_field(hasher: &mut blake3::Hasher, tag: u8, value: Option<&str>) {
    let value_len = value.map_or(0, str::len);
    let len = u64::try_from(value_len)
        .expect("fingerprint field length fits u64")
        .checked_add(1)
        .expect("fingerprint option length fits u64");
    hasher.update(&[tag]);
    hasher.update(&len.to_le_bytes());
    match value {
        Some(value) => {
            hasher.update(&[1]);
            hasher.update(value.as_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

/// Field 5 of the identity: 2 for a ModernBERT `config.json`, 1 for the BERT families.
fn architecture(config_json: &[u8]) -> u8 {
    let modernbert = serde_json::from_slice::<serde_json::Value>(config_json)
        .is_ok_and(|config| config["model_type"] == "modernbert");
    if modernbert {
        2
    } else {
        1
    }
}

fn pipeline_fingerprint_with_revision(
    config_json: &[u8],
    tokenizer_json: &[u8],
    weights: &[u8],
    cfg: &KodamaEmbedderConfig,
    pipeline_revision: u64,
) -> [u8; 32] {
    let KodamaEmbedderConfig {
        model_id: _,
        metric,
        pooling,
        passage_prefix,
        query_prefix,
        max_length,
        // Float vectors of one model stay compatible across devices.
        device: _,
        precision,
    } = cfg;
    let metric = match metric {
        EmbeddingMetric::Cosine => 1,
        EmbeddingMetric::L2 => 2,
        EmbeddingMetric::InnerProduct => 3,
    };
    let pooling = match pooling {
        Pooling::Cls => 1,
        Pooling::Mean => 2,
    };
    let max_length = u64::try_from(*max_length).expect("maximum token length fits u64");
    let arithmetic: &[u8] = match precision {
        Precision::Float => b"f32",
        Precision::Quantized => b"centered-int8",
    };

    let mut hasher = blake3::Hasher::new_derive_key(FINGERPRINT_CONTEXT);
    fingerprint_field(&mut hasher, 1, &pipeline_revision.to_le_bytes());
    fingerprint_field(&mut hasher, 2, config_json);
    fingerprint_field(&mut hasher, 3, tokenizer_json);
    fingerprint_field(&mut hasher, 4, weights);
    // Fields 5, 8 and 12 were settings once: the architecture, L2 normalization and a
    // batch of 16. Stored identities need the values those settings had.
    fingerprint_field(&mut hasher, 5, &[architecture(config_json)]);
    fingerprint_field(&mut hasher, 6, &[metric]);
    fingerprint_field(&mut hasher, 7, &[pooling]);
    fingerprint_field(&mut hasher, 8, &[1]);
    fingerprint_optional_field(&mut hasher, 9, passage_prefix.as_deref());
    fingerprint_optional_field(&mut hasher, 10, query_prefix.as_deref());
    fingerprint_field(&mut hasher, 11, &max_length.to_le_bytes());
    fingerprint_field(&mut hasher, 12, &16u64.to_le_bytes());
    fingerprint_field(&mut hasher, 13, arithmetic);
    *hasher.finalize().as_bytes()
}

fn pipeline_fingerprint(
    config_json: &[u8],
    tokenizer_json: &[u8],
    weights: &[u8],
    cfg: &KodamaEmbedderConfig,
) -> [u8; 32] {
    pipeline_fingerprint_with_revision(config_json, tokenizer_json, weights, cfg, PIPELINE_REVISION)
}

fn content_bound_model_id(label: &str, fingerprint: [u8; 32], pipeline_revision: u64) -> String {
    let fingerprint = blake3::Hash::from_bytes(fingerprint);
    format!("{label}@citadel-candle-v1-p{pipeline_revision}:{fingerprint}")
}

/// What a streaming call ended with, in this crate's errors.
fn finish(outcome: Result<usize, StreamError<EmbedError>>) -> Result<(), EmbedError> {
    match outcome {
        Ok(_) => Ok(()),
        Err(StreamError::Sink(error)) => Err(error),
        Err(StreamError::Inference(kodamaembed::Error::Interrupted)) => {
            Err(EmbedError::Interrupted)
        }
        Err(StreamError::Inference(error)) => Err(backend(error)),
    }
}

/// Asked by the engine once a batch's tokens are ready, before it is encoded.
fn stop_requested(cancel: Option<&CancelToken>) -> bool {
    #[cfg(test)]
    cancel_after_tokenization();
    cancel.is_some_and(CancelToken::is_cancelled)
}

/// Called by the engine with each encoded batch.
fn batch_encoded(cancel: Option<&CancelToken>) -> Result<(), EmbedError> {
    #[cfg(test)]
    cancel_after_model_forward();
    check_cancel(cancel)
}

#[derive(Clone, Copy)]
enum Side {
    Passage,
    Query,
}

/// A local sentence-embedding model (KodamaEmbed backend).
pub struct KodamaEmbedder {
    /// Shared by concurrent calls, which take turns on the device batch by batch.
    engine: kodamaembed::Embedder,
    metric: EmbeddingMetric,
    model_id: String,
}

impl KodamaEmbedder {
    /// Load from raw model bytes (no filesystem).
    pub fn from_bytes(
        config_json: &[u8],
        tokenizer_json: &[u8],
        weights: &[u8],
        cfg: KodamaEmbedderConfig,
    ) -> Result<Self, EmbedError> {
        let [config, tokenizer, weights] =
            [config_json, tokenizer_json, weights].map(ModelFile::from_bytes);
        Self::from_files(&config, &tokenizer, &weights, cfg)
    }

    /// Load from files read as [`ModelFile`]s: each was hashed once as it was read, so a
    /// caller can compare its SHA-256 before anything parses it.
    pub fn from_files(
        config: &ModelFile<'_>,
        tokenizer: &ModelFile<'_>,
        weights: &ModelFile<'_>,
        cfg: KodamaEmbedderConfig,
    ) -> Result<Self, EmbedError> {
        let model_label = normalize_model_id_label(&cfg.model_id).map_err(EmbedError::Backend)?;
        let fingerprint =
            pipeline_fingerprint(config.bytes(), tokenizer.bytes(), weights.bytes(), &cfg);
        let model_id = content_bound_model_id(&model_label, fingerprint, PIPELINE_REVISION);

        let spec = ModelSpec {
            passage_prefix: cfg.passage_prefix.as_deref().unwrap_or(""),
            query_prefix: cfg.query_prefix.as_deref().unwrap_or(""),
            max_length: cfg.max_length,
            pooling: cfg.pooling.engine(),
        };
        let engine = kodamaembed::Embedder::builder()
            .device(cfg.device.engine()?)
            .precision(cfg.precision.engine())
            .build_from_files(config, tokenizer, weights, spec)
            .map_err(backend)?;

        Ok(Self {
            engine,
            metric: cfg.metric,
            model_id,
        })
    }

    /// Load from a directory of `config.json` / `tokenizer.json` /
    /// `model.safetensors`.
    pub fn from_dir(dir: impl AsRef<Path>, cfg: KodamaEmbedderConfig) -> Result<Self, EmbedError> {
        let [config, tokenizer, weights] = read_model_dir(dir.as_ref())?;
        Self::from_files(&config, &tokenizer, &weights, cfg)
    }

    /// The device and backend the model runs on, as the engine names them.
    pub fn device_name(&self) -> &str {
        self.engine.device_name()
    }

    /// `BAAI/bge-small-en-v1.5` from a directory.
    pub fn bge_small(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::bge_small())
    }

    /// `BAAI/bge-base-en-v1.5` from a directory.
    pub fn bge_base(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::bge_base())
    }

    /// `BAAI/bge-large-en-v1.5` from a directory.
    pub fn bge_large(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::bge_large())
    }

    /// `sentence-transformers/all-MiniLM-L6-v2` from a directory.
    pub fn minilm_l6(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::minilm_l6())
    }

    /// `intfloat/e5-large` (the original v1) from a directory.
    pub fn e5_large(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::e5_large())
    }

    /// `intfloat/e5-large-v2` from a directory.
    pub fn e5_large_v2(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::e5_large_v2())
    }

    /// `ibm-granite/granite-embedding-english-r2` from a directory.
    pub fn granite_r2(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::granite_r2())
    }

    /// `Snowflake/snowflake-arctic-embed-l` / `-m-v1.5` from a directory.
    pub fn arctic(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::arctic())
    }

    /// `nomic-ai/modernbert-embed-base` from a directory.
    pub fn modernbert_embed(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, KodamaEmbedderConfig::modernbert_embed())
    }

    /// Embeds each text, rows in input order; the engine polls `cancel` before every batch.
    fn run(
        &self,
        texts: &[&str],
        side: Side,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Vec<f32>>, EmbedError> {
        check_cancel(cancel)?;
        let mut rows: Vec<Vec<f32>> = Vec::with_capacity(texts.len());
        let stop = || stop_requested(cancel);
        let sink = |batch: Batch<'_>| {
            batch_encoded(cancel)?;
            rows.extend(batch.values.chunks_exact(batch.dim).map(<[f32]>::to_vec));
            Ok(())
        };
        let texts = texts.iter().copied();
        finish(match side {
            Side::Passage => self.engine.embed_passages_until(texts, stop, sink),
            Side::Query => self.engine.embed_queries_until(texts, stop, sink),
        })?;
        check_cancel(cancel)?;
        Ok(rows)
    }

    fn checked(
        &self,
        texts: &[&str],
        side: Side,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Vec<f32>>, EmbedError> {
        check_cancel(cancel)?;
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self.run(texts, side, cancel)?;
        for row in &rows {
            check_cancel(cancel)?;
            ensure_finite(row, &self.model_id)?;
        }
        check_cancel(cancel)?;
        Ok(rows)
    }
}

impl Embedder for KodamaEmbedder {
    fn dim(&self) -> usize {
        self.engine.dim()
    }

    fn metric(&self) -> EmbeddingMetric {
        self.metric
    }

    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn embed_with_cancel(
        &self,
        texts: &[&str],
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Vec<f32>>, EmbedError> {
        self.checked(texts, Side::Passage, cancel)
    }

    fn embed_queries_with_cancel(
        &self,
        texts: &[&str],
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Vec<f32>>, EmbedError> {
        self.checked(texts, Side::Query, cancel)
    }
}

/// Settings for [`CrossEncoder::from_dir`].
#[derive(Debug, Clone)]
pub struct CrossEncoderConfig {
    /// The label the loaded reranker reports as its [`Reranker::model_id`].
    pub model_id: String,
    /// The tokens a `(query, passage)` pair is truncated to, special tokens included.
    pub max_length: usize,
    pub device: Device,
}

impl CrossEncoderConfig {
    /// `cross-encoder/ms-marco-MiniLM-L-6-v2` (BERT, 512-token pairs).
    pub fn ms_marco_minilm_l6() -> Self {
        Self {
            model_id: "ms-marco-MiniLM-L-6-v2".into(),
            max_length: 512,
            device: Device::Cpu,
        }
    }

    /// `ibm-granite/granite-embedding-reranker-english-r2` (ModernBERT, 1124-token
    /// pairs: the limit its tokenizer sets).
    pub fn granite_reranker_r2() -> Self {
        Self {
            model_id: "granite-embedding-reranker-english-r2".into(),
            max_length: 1124,
            device: Device::Cpu,
        }
    }

    /// Runs the model on `device` instead of the processor.
    pub fn with_device(mut self, device: Device) -> Self {
        self.device = device;
        self
    }
}

/// BERT or ModernBERT cross-encoder (one-logit classifier) for reranking; the logit
/// is the `(query, passage)` relevance score (monotonic, so no sigmoid).
pub struct CrossEncoder {
    /// Shared by concurrent calls, which take turns on the device batch by batch.
    engine: kodamaembed::Reranker,
    model_id: String,
}

impl CrossEncoder {
    /// Load from raw model bytes (no filesystem).
    pub fn from_bytes(
        config_json: &[u8],
        tokenizer_json: &[u8],
        weights: &[u8],
        cfg: CrossEncoderConfig,
    ) -> Result<Self, EmbedError> {
        let [config, tokenizer, weights] =
            [config_json, tokenizer_json, weights].map(ModelFile::from_bytes);
        Self::from_files(&config, &tokenizer, &weights, cfg)
    }

    /// Load from files read as [`ModelFile`]s, as [`KodamaEmbedder::from_files`].
    pub fn from_files(
        config: &ModelFile<'_>,
        tokenizer: &ModelFile<'_>,
        weights: &ModelFile<'_>,
        cfg: CrossEncoderConfig,
    ) -> Result<Self, EmbedError> {
        let engine = kodamaembed::Reranker::builder()
            .device(cfg.device.engine()?)
            .build_from_files(config, tokenizer, weights, cfg.max_length)
            .map_err(backend)?;
        Ok(Self {
            engine,
            model_id: cfg.model_id,
        })
    }

    /// Load from a directory of `config.json` / `tokenizer.json` /
    /// `model.safetensors`.
    pub fn from_dir(dir: impl AsRef<Path>, cfg: CrossEncoderConfig) -> Result<Self, EmbedError> {
        let [config, tokenizer, weights] = read_model_dir(dir.as_ref())?;
        Self::from_files(&config, &tokenizer, &weights, cfg)
    }

    /// `cross-encoder/ms-marco-MiniLM-L-6-v2` from a directory.
    pub fn ms_marco_minilm_l6(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, CrossEncoderConfig::ms_marco_minilm_l6())
    }

    /// `ibm-granite/granite-embedding-reranker-english-r2` from a directory.
    pub fn granite_reranker_r2(dir: impl AsRef<Path>) -> Result<Self, EmbedError> {
        Self::from_dir(dir, CrossEncoderConfig::granite_reranker_r2())
    }

    /// The device and backend the model runs on, as the engine names them.
    pub fn device_name(&self) -> &str {
        self.engine.device_name()
    }

    /// Score every `(query, passage)` pair: one relevance logit per passage, in input order.
    fn run(
        &self,
        query: &str,
        passages: &[&str],
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<f32>, EmbedError> {
        check_cancel(cancel)?;
        let mut scores = Vec::with_capacity(passages.len());
        let stop = || stop_requested(cancel);
        let sink = |batch: Batch<'_>| {
            batch_encoded(cancel)?;
            scores.extend_from_slice(batch.values);
            Ok(())
        };
        finish(
            self.engine
                .score_until(query, passages.iter().copied(), stop, sink),
        )?;
        check_cancel(cancel)?;
        Ok(scores)
    }
}

impl Reranker for CrossEncoder {
    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn rerank_with_cancel(
        &self,
        query: &str,
        passages: &[&str],
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<f32>, EmbedError> {
        check_cancel(cancel)?;
        if passages.is_empty() {
            return Ok(Vec::new());
        }
        let scores = self.run(query, passages, cancel)?;
        check_cancel(cancel)?;
        ensure_finite(&scores, &self.model_id)?;
        check_cancel(cancel)?;
        Ok(scores)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: f32, b: f32, eps: f32) -> bool {
        (a - b).abs() < eps
    }

    fn fingerprint_fixture() -> KodamaEmbedderConfig {
        KodamaEmbedderConfig {
            model_id: "fixture-label".into(),
            metric: EmbeddingMetric::Cosine,
            pooling: Pooling::Mean,
            passage_prefix: Some("passage: ".into()),
            query_prefix: Some("query: ".into()),
            max_length: 384,
            device: Device::Cpu,
            precision: Precision::Float,
        }
    }

    #[test]
    fn a_field_hashed_on_every_core_keeps_the_digest_of_one_thread() {
        let bytes: Vec<u8> = (0..3usize << 20).map(|index| (index % 251) as u8).collect();
        let mut field = blake3::Hasher::new();
        fingerprint_field(&mut field, 7, &bytes);
        let mut one_thread = blake3::Hasher::new();
        one_thread.update(&[7]);
        one_thread.update(&(bytes.len() as u64).to_le_bytes());
        one_thread.update(&bytes);
        assert_eq!(field.finalize(), one_thread.finalize());
    }

    #[test]
    fn pipeline_fingerprint_has_a_stable_known_answer() {
        let cfg = fingerprint_fixture();
        let fingerprint = pipeline_fingerprint(
            b"{\"hidden_size\":32}",
            b"{\"tokenizer\":\"wordpiece\"}",
            b"fixed safetensors bytes\0\xff",
            &cfg,
        );
        assert_eq!(
            fingerprint,
            [
                9, 214, 58, 246, 145, 158, 91, 166, 93, 14, 8, 154, 70, 33, 81, 188, 134, 177, 214,
                181, 68, 226, 33, 13, 226, 38, 28, 101, 15, 204, 199, 16,
            ],
            "changing fingerprint framing or pipeline policy requires a new scheme or revision"
        );
        assert_eq!(
            content_bound_model_id("fixture-label", fingerprint, PIPELINE_REVISION),
            "fixture-label@citadel-candle-v1-p1:09d63af6919e5ba65d0e089a462151bc86b1d6b544e2210de2261c650fccc710"
        );
    }

    /// Citadel 2.7.0 computed this identity for the fixture declared as ModernBERT.
    #[test]
    fn a_modernbert_fingerprint_matches_citadel_2() {
        let cfg = KodamaEmbedderConfig {
            pooling: Pooling::Cls,
            passage_prefix: None,
            query_prefix: None,
            max_length: 512,
            ..fingerprint_fixture()
        };
        let fingerprint = pipeline_fingerprint(
            b"{\"model_type\":\"modernbert\",\"hidden_size\":32}",
            b"{\"tokenizer\":\"bpe\"}",
            b"fixed safetensors bytes\0\xff",
            &cfg,
        );
        assert_eq!(
            fingerprint,
            [
                61, 42, 122, 217, 75, 100, 1, 210, 120, 71, 117, 67, 178, 37, 8, 116, 216, 255, 13,
                191, 72, 57, 47, 9, 72, 47, 10, 121, 81, 21, 137, 194,
            ],
            "ModernBERT regions written by Citadel 2 must keep attaching"
        );
    }

    #[test]
    fn every_pipeline_input_perturbs_the_fingerprint() {
        let config = b"config";
        let tokenizer = b"tokenizer";
        let weights = b"weights";
        let cfg = fingerprint_fixture();
        let base = pipeline_fingerprint(config, tokenizer, weights, &cfg);

        let mut variants = Vec::new();
        variants.push(pipeline_fingerprint(
            b"config changed",
            tokenizer,
            weights,
            &cfg,
        ));
        variants.push(pipeline_fingerprint(
            config,
            b"tokenizer changed",
            weights,
            &cfg,
        ));
        variants.push(pipeline_fingerprint(
            config,
            tokenizer,
            b"weights changed",
            &cfg,
        ));

        let metric_hashes = [
            EmbeddingMetric::Cosine,
            EmbeddingMetric::L2,
            EmbeddingMetric::InnerProduct,
        ]
        .map(|metric| {
            let mut changed = cfg.clone();
            changed.metric = metric;
            pipeline_fingerprint(config, tokenizer, weights, &changed)
        });
        for (index, left) in metric_hashes.iter().enumerate() {
            for right in &metric_hashes[index + 1..] {
                assert_ne!(left, right, "every metric needs a unique tag");
            }
        }
        variants.extend(metric_hashes[1..].iter().copied());

        let mut changed = cfg.clone();
        changed.pooling = Pooling::Cls;
        variants.push(pipeline_fingerprint(config, tokenizer, weights, &changed));
        let mut changed = cfg.clone();
        changed.precision = Precision::Quantized;
        variants.push(pipeline_fingerprint(config, tokenizer, weights, &changed));
        let mut changed = cfg.clone();
        changed.passage_prefix = Some("document: ".into());
        variants.push(pipeline_fingerprint(config, tokenizer, weights, &changed));
        let mut changed = cfg.clone();
        changed.query_prefix = Some("search: ".into());
        variants.push(pipeline_fingerprint(config, tokenizer, weights, &changed));
        let mut changed = cfg.clone();
        changed.max_length += 1;
        variants.push(pipeline_fingerprint(config, tokenizer, weights, &changed));
        variants.push(pipeline_fingerprint_with_revision(
            config,
            tokenizer,
            weights,
            &cfg,
            PIPELINE_REVISION + 1,
        ));

        for (index, variant) in variants.iter().enumerate() {
            assert_ne!(
                *variant, base,
                "pipeline input {index} was not fingerprinted"
            );
        }

        let mut moved = cfg.clone();
        moved.device = Device::Auto;
        assert_eq!(
            pipeline_fingerprint(config, tokenizer, weights, &moved),
            base,
            "a region must attach whatever device its model runs on"
        );
    }

    #[test]
    fn fingerprint_frames_fields_and_option_presence() {
        let cfg = fingerprint_fixture();
        assert_ne!(
            pipeline_fingerprint(b"a", b"bc", b"weights", &cfg),
            pipeline_fingerprint(b"ab", b"c", b"weights", &cfg),
            "artifact boundaries must not alias"
        );

        let mut left = cfg.clone();
        left.passage_prefix = Some("a".into());
        left.query_prefix = Some("bc".into());
        let mut right = cfg.clone();
        right.passage_prefix = Some("ab".into());
        right.query_prefix = Some("c".into());
        assert_ne!(
            pipeline_fingerprint(b"c", b"t", b"w", &left),
            pipeline_fingerprint(b"c", b"t", b"w", &right),
            "prefix boundaries must not alias"
        );

        let mut none = cfg.clone();
        none.passage_prefix = None;
        let mut empty = cfg;
        empty.passage_prefix = Some(String::new());
        assert_ne!(
            pipeline_fingerprint(b"c", b"t", b"w", &none),
            pipeline_fingerprint(b"c", b"t", b"w", &empty),
            "an absent prefix differs from an explicitly empty prefix"
        );
    }

    #[test]
    fn friendly_label_is_not_pipeline_fingerprint_material() {
        let first = fingerprint_fixture();
        let mut renamed = first.clone();
        renamed.model_id = "another-friendly-label".into();
        let first_fingerprint = pipeline_fingerprint(b"c", b"t", b"w", &first);
        let renamed_fingerprint = pipeline_fingerprint(b"c", b"t", b"w", &renamed);
        assert_eq!(first_fingerprint, renamed_fingerprint);
        assert_ne!(
            content_bound_model_id(&first.model_id, first_fingerprint, PIPELINE_REVISION),
            content_bound_model_id(&renamed.model_id, renamed_fingerprint, PIPELINE_REVISION),
            "the human label remains part of the complete persisted identity"
        );
    }

    #[test]
    fn placeholder_labels_are_rejected_before_artifacts_are_loaded() {
        for label in ["", "   ", "unknown", " UNKNOWN ", "default", " Default "] {
            let mut cfg = fingerprint_fixture();
            cfg.model_id = label.into();
            let result = KodamaEmbedder::from_bytes(b"bad config", b"bad tokenizer", &[], cfg);
            let Err(error) = result else {
                panic!("placeholder label {label:?} unexpectedly loaded")
            };
            assert!(
                error.to_string().contains("model id"),
                "label {label:?} reached artifact parsing: {error}"
            );
        }
    }

    /// These settings are stored identity: changing one orphans every region of that model.
    #[test]
    fn presets_keep_their_settings() {
        let e5 = (Some("passage: "), Some("query: "));
        let arctic = Some("Represent this sentence for searching relevant passages: ");
        let nomic = (Some("search_document: "), Some("search_query: "));
        let symmetric = (None, None);
        let expected = [
            (
                KodamaEmbedderConfig::bge_small(),
                "bge-small-en-v1.5",
                Pooling::Cls,
                symmetric,
                512,
            ),
            (
                KodamaEmbedderConfig::bge_base(),
                "bge-base-en-v1.5",
                Pooling::Cls,
                symmetric,
                512,
            ),
            (
                KodamaEmbedderConfig::bge_large(),
                "bge-large-en-v1.5",
                Pooling::Cls,
                symmetric,
                512,
            ),
            (
                KodamaEmbedderConfig::minilm_l6(),
                "all-MiniLM-L6-v2",
                Pooling::Mean,
                symmetric,
                256,
            ),
            (
                KodamaEmbedderConfig::e5_large(),
                "e5-large",
                Pooling::Mean,
                e5,
                512,
            ),
            (
                KodamaEmbedderConfig::e5_large_v2(),
                "e5-large-v2",
                Pooling::Mean,
                e5,
                512,
            ),
            (
                KodamaEmbedderConfig::granite_r2(),
                "granite-embedding-english-r2",
                Pooling::Cls,
                symmetric,
                8192,
            ),
            (
                KodamaEmbedderConfig::arctic(),
                "snowflake-arctic-embed",
                Pooling::Cls,
                (None, arctic),
                512,
            ),
            (
                KodamaEmbedderConfig::modernbert_embed(),
                "modernbert-embed-base",
                Pooling::Mean,
                nomic,
                8192,
            ),
        ];
        for (preset, model_id, pooling, (passage_prefix, query_prefix), max_length) in expected {
            assert_eq!(preset.model_id, model_id);
            assert_eq!(preset.metric, EmbeddingMetric::Cosine, "{model_id}");
            assert_eq!(preset.pooling, pooling, "{model_id}");
            assert_eq!(
                preset.passage_prefix.as_deref(),
                passage_prefix,
                "{model_id}"
            );
            assert_eq!(preset.query_prefix.as_deref(), query_prefix, "{model_id}");
            assert_eq!(preset.max_length, max_length, "{model_id}");
            assert_eq!(preset.device, Device::Cpu, "{model_id}");
            assert_eq!(preset.precision, Precision::Float, "{model_id}");
        }
    }

    #[test]
    fn a_preset_takes_another_device_and_precision() {
        let cfg = KodamaEmbedderConfig::e5_large()
            .with_device(Device::Auto)
            .with_precision(Precision::Quantized);
        assert_eq!(
            (cfg.device, cfg.precision),
            (Device::Auto, Precision::Quantized)
        );
        let reranker = CrossEncoderConfig::ms_marco_minilm_l6().with_device(Device::Cuda(1));
        assert_eq!(reranker.device, Device::Cuda(1));
    }

    #[test]
    fn device_names_parse() {
        for (name, device) in [
            ("cpu", Device::Cpu),
            ("auto", Device::Auto),
            ("cuda", Device::Cuda(0)),
            ("cuda:1", Device::Cuda(1)),
            ("vulkan", Device::Vulkan(None)),
            ("vulkan:2", Device::Vulkan(Some(2))),
        ] {
            assert_eq!(name.parse::<Device>().unwrap(), device, "{name}");
        }
        for name in [
            "",
            "gpu",
            "CPU",
            "cpu:0",
            "auto:1",
            "cuda:",
            "cuda:x",
            "vulkan:-1",
        ] {
            let error: MemError = name.parse::<Device>().unwrap_err();
            assert!(
                error.to_string().contains("device must be"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn precision_names_parse() {
        assert_eq!("float".parse::<Precision>().unwrap(), Precision::Float);
        assert_eq!(
            "quantized".parse::<Precision>().unwrap(),
            Precision::Quantized
        );
        for name in ["", "int8", "Float", "fp32"] {
            let error: MemError = name.parse::<Precision>().unwrap_err();
            assert!(
                error.to_string().contains("precision must be"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn preset_names_parse() {
        for (name, model_id) in [
            ("bge-small", "bge-small-en-v1.5"),
            ("bge-base", "bge-base-en-v1.5"),
            ("bge-large", "bge-large-en-v1.5"),
            ("minilm", "all-MiniLM-L6-v2"),
            ("e5-large", "e5-large"),
            ("e5-large-v2", "e5-large-v2"),
            ("granite-r2", "granite-embedding-english-r2"),
            ("arctic", "snowflake-arctic-embed"),
            ("modernbert-embed", "modernbert-embed-base"),
        ] {
            let preset: KodamaEmbedderConfig = name.parse().unwrap();
            assert_eq!(preset.model_id, model_id, "{name}");
        }
        for name in ["", "e5", "E5-Large", "bge-small-en-v1.5"] {
            let error: MemError = name.parse::<KodamaEmbedderConfig>().unwrap_err();
            assert!(
                error.to_string().contains("preset must be"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn a_device_names_the_same_one_to_the_engine() {
        for (device, engine) in [
            (Device::Cpu, kodamaembed::Device::Cpu),
            (Device::Cuda(1), kodamaembed::Device::Cuda(1)),
            (Device::Vulkan(Some(2)), kodamaembed::Device::Vulkan(2)),
            (Device::Auto, kodamaembed::Device::Auto),
        ] {
            assert_eq!(device.engine().unwrap(), engine);
        }
    }

    const SPECIAL_TOKENS: [&str; 4] = ["[PAD]", "[UNK]", "[CLS]", "[SEP]"];
    const HIDDEN: usize = 32;
    const INTERMEDIATE: usize = 64;
    const LAYERS: usize = 2;
    const POSITIONS: usize = 64;
    const SEGMENTS: usize = 2;

    fn synthetic_config(vocab_size: usize) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "model_type": "bert", "hidden_size": HIDDEN, "num_attention_heads": 2,
            "num_hidden_layers": LAYERS, "intermediate_size": INTERMEDIATE,
            "vocab_size": vocab_size, "max_position_embeddings": POSITIONS,
            "type_vocab_size": SEGMENTS, "layer_norm_eps": 1e-12, "hidden_act": "gelu",
        }))
        .unwrap()
    }

    /// A WordPiece tokenizer over whitespace-split words: the special tokens, then `words`.
    fn synthetic_tokenizer(words: &[&str]) -> Vec<u8> {
        let vocab: serde_json::Map<String, serde_json::Value> = SPECIAL_TOKENS
            .iter()
            .chain(words)
            .enumerate()
            .map(|(id, token)| (token.to_string(), id.into()))
            .collect();
        serde_json::to_vec(&serde_json::json!({
            "version": "1.0", "truncation": null, "padding": null, "added_tokens": [],
            "normalizer": null, "pre_tokenizer": {"type": "Whitespace"},
            "post_processor": null, "decoder": null,
            "model": {
                "type": "WordPiece", "unk_token": "[UNK]", "continuing_subword_prefix": "##",
                "max_input_chars_per_word": 100, "vocab": vocab,
            },
        }))
        .unwrap()
    }

    /// The names and shapes of the BERT's tensors; a cross-encoder adds a pooler and a classifier.
    fn synthetic_tensors(vocab_size: usize, cross_encoder: bool) -> Vec<(String, Vec<usize>)> {
        // A cross-encoder checkpoint keeps the encoder and the pooler under `bert.`.
        let bert = if cross_encoder { "bert." } else { "" };
        let mut tensors = vec![
            (
                format!("{bert}embeddings.word_embeddings.weight"),
                vec![vocab_size, HIDDEN],
            ),
            (
                format!("{bert}embeddings.position_embeddings.weight"),
                vec![POSITIONS, HIDDEN],
            ),
            (
                format!("{bert}embeddings.token_type_embeddings.weight"),
                vec![SEGMENTS, HIDDEN],
            ),
        ];
        let mut biased = Vec::new();
        let mut norms = vec![format!("{bert}embeddings.LayerNorm")];
        for layer in 0..LAYERS {
            let root = format!("{bert}encoder.layer.{layer}");
            for (part, outputs, inputs) in [
                ("attention.self.query", HIDDEN, HIDDEN),
                ("attention.self.key", HIDDEN, HIDDEN),
                ("attention.self.value", HIDDEN, HIDDEN),
                ("attention.output.dense", HIDDEN, HIDDEN),
                ("intermediate.dense", INTERMEDIATE, HIDDEN),
                ("output.dense", HIDDEN, INTERMEDIATE),
            ] {
                biased.push((format!("{root}.{part}"), outputs, inputs));
            }
            norms.push(format!("{root}.attention.output.LayerNorm"));
            norms.push(format!("{root}.output.LayerNorm"));
        }
        if cross_encoder {
            biased.push(("bert.pooler.dense".to_owned(), HIDDEN, HIDDEN));
            biased.push(("classifier".to_owned(), 1, HIDDEN));
        }
        for (name, outputs, inputs) in biased {
            tensors.push((format!("{name}.weight"), vec![outputs, inputs]));
            tensors.push((format!("{name}.bias"), vec![outputs]));
        }
        for name in norms {
            tensors.push((format!("{name}.weight"), vec![HIDDEN]));
            tensors.push((format!("{name}.bias"), vec![HIDDEN]));
        }
        tensors
    }

    /// The value at `index` of the tensor `name`: an FNV-1a hash of both, spread over +-0.05.
    fn synthetic_weight(name: &str, index: usize) -> f32 {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for byte in name
            .bytes()
            .chain(u64::try_from(index).unwrap().to_le_bytes())
        {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        let unit = ((hash >> 40) as u32) as f32 / 16_777_215.0;
        (unit - 0.5) * 0.1
    }

    /// A safetensors file of the tensors: the header's length, the header, then the values.
    fn synthetic_checkpoint(tensors: &[(String, Vec<usize>)]) -> Vec<u8> {
        let mut header = serde_json::Map::new();
        let mut data = Vec::new();
        for (name, shape) in tensors {
            let start = data.len();
            for index in 0..shape.iter().product::<usize>() {
                data.extend(synthetic_weight(name, index).to_le_bytes());
            }
            header.insert(
                name.clone(),
                serde_json::json!({
                    "dtype": "F32", "shape": shape, "data_offsets": [start, data.len()],
                }),
            );
        }
        let header = serde_json::to_vec(&header).unwrap();
        let mut bytes = (header.len() as u64).to_le_bytes().to_vec();
        bytes.extend(header);
        bytes.extend(data);
        bytes
    }

    /// A tiny BERT with deterministic weights; it runs the full path in CI offline.
    fn synthetic_artifacts() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        let words = ["hello", "world", "test", "foo", "query", "passage"];
        let vocab_size = SPECIAL_TOKENS.len() + words.len();
        (
            synthetic_config(vocab_size),
            synthetic_tokenizer(&words),
            synthetic_checkpoint(&synthetic_tensors(vocab_size, false)),
        )
    }

    fn synthetic_artifact_config() -> KodamaEmbedderConfig {
        KodamaEmbedderConfig {
            model_id: "synthetic-artifact".into(),
            metric: EmbeddingMetric::Cosine,
            pooling: Pooling::Mean,
            passage_prefix: None,
            query_prefix: None,
            max_length: 64,
            device: Device::Cpu,
            precision: Precision::Float,
        }
    }

    fn synthetic_embedder_with(cfg: KodamaEmbedderConfig) -> KodamaEmbedder {
        let (config_json, tokenizer_json, weights) = synthetic_artifacts();
        KodamaEmbedder::from_bytes(&config_json, &tokenizer_json, &weights, cfg).unwrap()
    }

    fn synthetic_embedder() -> KodamaEmbedder {
        synthetic_embedder_with(synthetic_artifact_config())
    }

    /// The device the local-only tests run on: `CITADEL_TEST_DEVICE`, else the processor.
    fn test_device() -> Device {
        std::env::var("CITADEL_TEST_DEVICE").map_or(Device::Cpu, |name| name.parse().unwrap())
    }

    #[test]
    fn a_loaded_model_reports_its_device() {
        let embedder = synthetic_embedder();
        assert!(
            embedder.device_name().starts_with("CPU"),
            "{}",
            embedder.device_name()
        );
        let reranker = synthetic_cross_encoder();
        assert!(
            reranker.device_name().starts_with("CPU"),
            "{}",
            reranker.device_name()
        );
    }

    /// The engine refuses the preset from the settings alone, before it reads a file.
    #[test]
    fn quantized_precision_is_refused_for_other_models() {
        let (config_json, tokenizer_json, weights) = synthetic_artifacts();
        let cfg = synthetic_artifact_config().with_precision(Precision::Quantized);
        let Err(error) = KodamaEmbedder::from_bytes(&config_json, &tokenizer_json, &weights, cfg)
        else {
            panic!("a tiny model loaded as the quantized preset")
        };
        assert!(error.to_string().contains("quantized"), "{error}");
    }

    #[test]
    fn from_bytes_and_from_dir_publish_the_content_bound_identity() {
        let (config_json, tokenizer_json, weights) = synthetic_artifacts();
        let cfg = synthetic_artifact_config();
        let fingerprint = pipeline_fingerprint(&config_json, &tokenizer_json, &weights, &cfg);
        let expected = content_bound_model_id(&cfg.model_id, fingerprint, PIPELINE_REVISION);

        let from_bytes =
            KodamaEmbedder::from_bytes(&config_json, &tokenizer_json, &weights, cfg.clone())
                .unwrap();
        assert_eq!(from_bytes.model_id(), expected);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config.json"), &config_json).unwrap();
        std::fs::write(dir.path().join("tokenizer.json"), &tokenizer_json).unwrap();
        std::fs::write(dir.path().join("model.safetensors"), &weights).unwrap();
        let from_dir = KodamaEmbedder::from_dir(dir.path(), cfg).unwrap();
        assert_eq!(from_dir.model_id(), expected);
        assert_eq!(
            from_dir.model_id().rsplit_once(':').unwrap().1.len(),
            64,
            "the complete 256-bit fingerprint must be retained"
        );
    }

    #[test]
    fn pipeline_revision_pins_reference_inference_output() {
        let embedder = synthetic_embedder();
        let output = embedder.embed(&["hello world"]).unwrap().remove(0);
        let expected = [
            -0.203_813, -0.330_531, 0.014_233, 0.255_428, 0.099_244, 0.131_812, 0.357_670,
            -0.191_728, -0.219_566, -0.457_037, 0.090_915, 0.159_536, 0.108_990, 0.138_407,
            0.010_061, -0.169_396, -0.268_809, -0.019_827, 0.026_564, 0.083_869, 0.115_970,
            0.160_870, -0.051_976, -0.138_320, 0.172_926, -0.062_050, 0.069_390, 0.038_648,
            0.131_878, 0.154_857, 0.017_256, -0.133_886,
        ];
        assert_eq!(output.len(), expected.len());
        let max_abs_error = output
            .iter()
            .zip(expected)
            .map(|(actual, expected)| (actual - expected).abs())
            .fold(0.0f32, f32::max);
        assert!(
            max_abs_error <= 1e-4,
            "an inference change requires bumping PIPELINE_REVISION; max error {max_abs_error}"
        );
    }

    #[test]
    fn a_region_refuses_changed_artifacts_under_the_same_friendly_label() {
        let (config_json, tokenizer_json, weights) = synthetic_artifacts();
        let mut changed_weights = weights.clone();
        *changed_weights.last_mut().unwrap() ^= 1;
        let cfg = synthetic_artifact_config();
        let original =
            KodamaEmbedder::from_bytes(&config_json, &tokenizer_json, &weights, cfg.clone())
                .unwrap();
        let changed =
            KodamaEmbedder::from_bytes(&config_json, &tokenizer_json, &changed_weights, cfg)
                .unwrap();
        assert_ne!(original.model_id(), changed.model_id());

        let dir = tempfile::tempdir().unwrap();
        let db = std::sync::Arc::new(
            citadel::DatabaseBuilder::new(dir.path().join("provenance.citadel"))
                .passphrase(b"test-passphrase")
                .argon2_profile(citadel::Argon2Profile::Iot)
                .create()
                .unwrap(),
        );
        let engine = crate::MemoryEngine::open(std::sync::Arc::clone(&db)).unwrap();
        engine
            .create_region("notes", std::sync::Arc::new(original))
            .unwrap();
        drop(engine);

        let reopened = crate::MemoryEngine::open(db).unwrap();
        let error = reopened
            .attach_existing_region("notes", std::sync::Arc::new(changed))
            .expect_err("changed model bytes reused vectors written by another artifact");
        assert!(
            matches!(error, crate::MemError::ModelMismatch { .. }),
            "expected a model mismatch, got {error:?}"
        );
    }

    #[test]
    fn synthetic_model_embeds_normalized_and_deterministic() {
        let e = synthetic_embedder();
        assert_eq!(e.dim(), 32);
        assert_eq!(e.metric(), EmbeddingMetric::Cosine);

        let out = e.embed(&["hello world", "test"]).unwrap();
        assert_eq!(out.len(), 2, "one vector per input");
        assert!(out.iter().all(|v| v.len() == 32), "dim matches config");
        for v in &out {
            let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
            assert!(approx(norm, 1.0, 1e-4), "L2-normalized, got {norm}");
        }

        let again = e.embed(&["hello world", "test"]).unwrap();
        assert_eq!(out, again, "deterministic for identical input");

        assert!(e.embed(&[]).unwrap().is_empty(), "empty batch -> empty");
        assert!(e.embed_queries(&[]).unwrap().is_empty());
    }

    #[test]
    fn asymmetric_prefixes_split_passage_and_query_encodings() {
        // Symmetric model: both sides encode identically.
        let symmetric = synthetic_embedder();
        assert_eq!(
            symmetric.embed(&["hello world"]).unwrap(),
            symmetric.embed_queries(&["hello world"]).unwrap()
        );

        // E5-style asymmetric prefixes: each side must equal the manually
        // prefixed raw encoding, and the two sides must differ.
        let asymmetric = synthetic_embedder_with(KodamaEmbedderConfig {
            passage_prefix: Some("passage ".into()),
            query_prefix: Some("query ".into()),
            ..synthetic_artifact_config()
        });
        let passage = asymmetric.embed(&["hello world"]).unwrap();
        let query = asymmetric.embed_queries(&["hello world"]).unwrap();
        assert_ne!(passage, query, "prefixes must separate the two sides");

        assert_eq!(passage, symmetric.embed(&["passage hello world"]).unwrap());
        assert_eq!(query, symmetric.embed(&["query hello world"]).unwrap());
    }

    #[test]
    #[ignore = "needs CITADEL_BGE_SMALL_DIR pointing at a local bge-small-en-v1.5 dir"]
    fn bge_small_loads_real_model_and_embeds_semantically() {
        let dir = std::env::var("CITADEL_BGE_SMALL_DIR")
            .expect("set CITADEL_BGE_SMALL_DIR to a local bge-small-en-v1.5 directory");
        let cfg = KodamaEmbedderConfig::bge_small().with_device(test_device());
        let e = KodamaEmbedder::from_dir(&dir, cfg).expect("load bge-small from dir");
        assert_eq!(e.dim(), 384, "bge-small-en-v1.5 is 384-dim");

        let out = e
            .embed(&[
                "the database schema lives in src/schema.rs",
                "where is the db table layout defined",
                "a recipe for tomato soup",
            ])
            .unwrap();
        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|v| v.len() == 384));

        // bge vectors are L2-normalized, so a dot product is the cosine
        // similarity.
        let cos = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
        let related = cos(&out[0], &out[1]);
        let unrelated = cos(&out[0], &out[2]);
        assert!(
            related > unrelated,
            "semantic ordering broke: related={related} unrelated={unrelated}"
        );
    }

    #[test]
    #[ignore = "needs CITADEL_GRANITE_R2_DIR pointing at a local granite-embedding-english-r2 dir"]
    fn granite_r2_loads_and_distinguishes_lean_negation() {
        let dir = std::env::var("CITADEL_GRANITE_R2_DIR")
            .expect("set CITADEL_GRANITE_R2_DIR to a local granite-embedding-english-r2 directory");
        let cfg = KodamaEmbedderConfig::granite_r2().with_device(test_device());
        let e = KodamaEmbedder::from_dir(&dir, cfg).expect("load granite-r2 from dir");
        assert_eq!(e.dim(), 768, "granite-embedding-english-r2 is 768-dim");

        // The property that disqualified the BERT-vocab tier: a negation-only
        // difference must be visible at the input layer. With NFD+strip-accents
        // WordPiece, `=` and not-equal tokenize identically and these two
        // statements collapse; granite's byte-BPE must keep them apart.
        let out = e
            .embed(&[
                "\u{2200} (a b : \u{2115}), a + b = b + a",
                "\u{2200} (a b : \u{2115}), a + b \u{2260} b + a",
                "\u{2200} (n m : \u{2115}), n + m = m + n",
                "theorem about continuous functions on compact spaces",
            ])
            .unwrap();
        assert_eq!(out.len(), 4);
        assert!(out.iter().all(|v| v.len() == 768));
        for v in &out {
            let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
            assert!(approx(norm, 1.0, 1e-3), "L2-normalized, got {norm}");
        }

        let cos = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
        let negation = cos(&out[0], &out[1]);
        let renamed = cos(&out[0], &out[2]);
        let unrelated = cos(&out[0], &out[3]);
        eprintln!("GRANITE cos: negation={negation} alpha-renamed={renamed} unrelated={unrelated}");
        // The negation may legitimately sit closer than a rename (one character
        // of surface difference vs four) - the vector tier is a recall widener
        // and a recalled negation is refuted downstream by the kernel. What
        // must hold: the pair is not input-identical (the BERT-vocab failure
        // mode, cos ~1.0), and both restatements rank far above unrelated text.
        assert!(
            negation < 0.999,
            "negation-only pair must not collapse to identity: {negation}"
        );
        assert!(
            renamed > unrelated && negation > unrelated,
            "restatements must outrank unrelated text: renamed={renamed} negation={negation} unrelated={unrelated}"
        );
    }

    /// Real-model integration (local-only; not run in CI): text past token 512 reaches the vector.
    #[test]
    #[ignore = "needs CITADEL_GRANITE_R2_DIR pointing at a local granite-embedding-english-r2 dir"]
    fn granite_r2_reads_text_past_512_tokens() {
        let dir = std::env::var("CITADEL_GRANITE_R2_DIR")
            .expect("set CITADEL_GRANITE_R2_DIR to a local granite-embedding-english-r2 directory");
        let shared = "The quarterly report lists revenue by region. ".repeat(120);
        let texts = [
            format!("{shared}The meeting moved to Tuesday because the room was booked."),
            format!("{shared}Bring an umbrella tomorrow, the forecast says heavy rain."),
        ];
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let cosine = |cfg: KodamaEmbedderConfig| {
            let embedder = KodamaEmbedder::from_dir(&dir, cfg.with_device(test_device())).unwrap();
            let out = embedder.embed(&texts).unwrap();
            out[0].iter().zip(&out[1]).map(|(x, y)| x * y).sum::<f32>()
        };
        let cut = cosine(KodamaEmbedderConfig {
            max_length: 512,
            ..KodamaEmbedderConfig::granite_r2()
        });
        let full = cosine(KodamaEmbedderConfig::granite_r2());
        eprintln!("GRANITE long text cos: cut at 512 = {cut}, full length = {full}");
        assert!(
            cut > 0.9999,
            "512 tokens end inside the shared text: cosine {cut}"
        );
        assert!(
            full < cut - 1e-3,
            "the differing endings were cut off: cosine {full}"
        );
    }

    /// Real-model integration (local-only; not run in CI): the INT8 preset ranks like float.
    #[test]
    #[ignore = "needs CITADEL_EMBEDDER_DIR -> the intfloat/e5-large files, and an AVX-VNNI processor"]
    fn quantized_e5_large_ranks_like_float_under_its_own_identity() {
        let dir = std::env::var("CITADEL_EMBEDDER_DIR")
            .expect("set CITADEL_EMBEDDER_DIR to a local intfloat/e5-large directory");
        let load = |precision| {
            let cfg = KodamaEmbedderConfig::e5_large()
                .with_device(test_device())
                .with_precision(precision);
            KodamaEmbedder::from_dir(&dir, cfg).unwrap()
        };
        let (float, quantized) = (load(Precision::Float), load(Precision::Quantized));
        assert_ne!(float.model_id(), quantized.model_id());

        let passages = [
            "Maya took the train to Boston to attend a jazz concert.",
            "The red bicycle was repaired in the garage yesterday.",
        ];
        let cos = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
        let mut answers = Vec::new();
        for embedder in [&float, &quantized] {
            let stored = embedder.embed(&passages).unwrap();
            let query = embedder
                .embed_queries(&["Where did Maya travel?"])
                .unwrap()
                .remove(0);
            assert!(
                cos(&query, &stored[0]) > cos(&query, &stored[1]),
                "{}: the answer ranks below unrelated text",
                embedder.device_name()
            );
            answers.push(stored.into_iter().next().unwrap());
        }
        eprintln!(
            "E5 float vs quantized cos: {} ({} / {})",
            cos(&answers[0], &answers[1]),
            float.device_name(),
            quantized.device_name()
        );
    }

    /// A tiny cross-encoder with deterministic weights; it runs the full rerank path in CI offline.
    fn synthetic_cross_encoder() -> CrossEncoder {
        let words = ["hello", "world", "test", "foo"];
        let vocab_size = SPECIAL_TOKENS.len() + words.len();
        CrossEncoder::from_bytes(
            &synthetic_config(vocab_size),
            &synthetic_tokenizer(&words),
            &synthetic_checkpoint(&synthetic_tensors(vocab_size, true)),
            CrossEncoderConfig {
                model_id: "synthetic-ce".into(),
                max_length: 64,
                device: Device::Cpu,
            },
        )
        .unwrap()
    }

    #[test]
    fn built_in_models_poll_after_tokenization_and_forward_work() {
        let embedder = synthetic_embedder();
        let token = CancelToken::new();
        CANCEL_AFTER_TOKENIZATION.with(|slot| *slot.borrow_mut() = Some(token.clone()));
        assert!(matches!(
            embedder.embed_with_cancel(&["hello world"], Some(&token)),
            Err(EmbedError::Interrupted)
        ));

        let token = CancelToken::new();
        CANCEL_AFTER_MODEL_FORWARD.with(|slot| *slot.borrow_mut() = Some(token.clone()));
        assert!(matches!(
            embedder.embed_with_cancel(&["hello world"], Some(&token)),
            Err(EmbedError::Interrupted)
        ));

        let reranker = synthetic_cross_encoder();
        let token = CancelToken::new();
        CANCEL_AFTER_TOKENIZATION.with(|slot| *slot.borrow_mut() = Some(token.clone()));
        assert!(matches!(
            reranker.rerank_with_cancel("hello", &["world"], Some(&token)),
            Err(EmbedError::Interrupted)
        ));

        let token = CancelToken::new();
        CANCEL_AFTER_MODEL_FORWARD.with(|slot| *slot.borrow_mut() = Some(token.clone()));
        assert!(matches!(
            reranker.rerank_with_cancel("hello", &["world"], Some(&token)),
            Err(EmbedError::Interrupted)
        ));
    }

    #[test]
    fn synthetic_cross_encoder_scores_each_passage_deterministically() {
        let ce = synthetic_cross_encoder();
        let scores = ce
            .rerank("hello world", &["hello world", "test foo", "world"])
            .unwrap();
        assert_eq!(scores.len(), 3, "one score per passage");
        let again = ce
            .rerank("hello world", &["hello world", "test foo", "world"])
            .unwrap();
        assert_eq!(scores, again, "deterministic for identical input");
        assert!(
            ce.rerank("hello", &[]).unwrap().is_empty(),
            "empty -> empty"
        );
        assert_eq!(ce.model_id(), "synthetic-ce");
    }

    #[test]
    fn ensure_finite_rejects_nan_and_infinity() {
        assert!(ensure_finite(&[0.0, 1.5, -2.0], "m").is_ok());
        assert!(ensure_finite(&[0.0, f32::NAN], "m").is_err());
        assert!(ensure_finite(&[f32::NEG_INFINITY], "m").is_err());
    }

    /// Many mixed-length passages in one call score as each does alone, in input order.
    #[test]
    fn rerank_chunked_batch_matches_per_pair_scores() {
        let ce = synthetic_cross_encoder();
        let words = ["hello", "world", "test", "foo"];
        let mut passages = Vec::new();
        for i in 0..600 {
            let len = 1 + (i * 7) % 50;
            let mut p = String::new();
            for j in 0..len {
                if j > 0 {
                    p.push(' ');
                }
                p.push_str(words[(i + j) % words.len()]);
            }
            passages.push(p);
        }

        let refs: Vec<&str> = passages.iter().map(String::as_str).collect();
        let batched = ce.rerank("hello world", &refs).unwrap();
        assert_eq!(batched.len(), refs.len(), "one score per passage");
        for (i, &p) in refs.iter().enumerate() {
            let solo = ce.rerank("hello world", &[p]).unwrap()[0];
            assert!(
                approx(batched[i], solo, 1e-4),
                "passage {i}: batched={} solo={solo}",
                batched[i]
            );
        }
    }

    /// Real-model integration (local-only; not run in CI); `CITADEL_TEST_DEVICE` picks a GPU.
    #[test]
    #[ignore = "needs CITADEL_RERANKER_DIR -> a local ms-marco-MiniLM-L-6-v2 directory"]
    fn real_cross_encoder_is_finite_and_batch_consistent() {
        let dir = std::env::var("CITADEL_RERANKER_DIR")
            .expect("set CITADEL_RERANKER_DIR to a local ms-marco-MiniLM-L-6-v2 directory");
        let cfg = CrossEncoderConfig::ms_marco_minilm_l6().with_device(test_device());
        let ce = CrossEncoder::from_dir(dir, cfg).unwrap();
        let passages: Vec<String> = (0..96)
            .map(|i| {
                let filler = " and we compared ticket prices for the jazz concert".repeat(i % 5);
                format!("Turn {i}: we planned the trip to Boston{filler}.")
            })
            .collect();
        let refs: Vec<&str> = passages.iter().map(String::as_str).collect();
        let batched = ce.rerank("what trip did they plan?", &refs).unwrap();
        assert_eq!(batched.len(), refs.len(), "one score per passage");
        for (i, &p) in refs.iter().enumerate() {
            let solo = ce.rerank("what trip did they plan?", &[p]).unwrap()[0];
            assert!(
                (batched[i] - solo).abs() < 0.05,
                "passage {i}: batched={} solo={solo}",
                batched[i]
            );
        }
    }

    /// Real-model integration (local-only; not run in CI): a ModernBERT cross-encoder
    /// ranks the passage that answers the query above an unrelated one.
    #[test]
    #[ignore = "needs CITADEL_GRANITE_RERANKER_DIR -> a local granite-embedding-reranker-english-r2 directory"]
    fn granite_reranker_r2_ranks_the_answer_above_unrelated_text() {
        let dir = std::env::var("CITADEL_GRANITE_RERANKER_DIR").expect(
            "set CITADEL_GRANITE_RERANKER_DIR to a local granite-embedding-reranker-english-r2 directory",
        );
        let cfg = CrossEncoderConfig::granite_reranker_r2().with_device(test_device());
        let ce = CrossEncoder::from_dir(dir, cfg).unwrap();
        let scores = ce
            .rerank(
                "what trip did they plan?",
                &[
                    "We planned the trip to Boston and compared ticket prices.",
                    "The red bicycle was repaired in the garage yesterday.",
                ],
            )
            .unwrap();
        assert_eq!(scores.len(), 2, "one score per passage");
        assert!(scores.iter().all(|score| score.is_finite()));
        assert!(
            scores[0] > scores[1],
            "relevance ordering broke: answer={} unrelated={}",
            scores[0],
            scores[1]
        );
        assert_eq!(ce.model_id(), "granite-embedding-reranker-english-r2");
    }
}
