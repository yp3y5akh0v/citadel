//! Token-free proof that semantic recall (citadel-vector ANN via a real e5-large
//! embedder) surfaces a MEANING-relevant memory the word-overlap MockEmbedder misses.
//!
//! Ignored: needs a local e5-large dir in CITADEL_EMBEDDER_DIR. Run:
//!   CITADEL_EMBEDDER_DIR=... cargo test -p citadeldb-ai --features kodama-embed \
//!     --test it recall_quality -- --ignored --nocapture
#![cfg(feature = "kodama-embed")]

use std::sync::Arc;

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_ai::BeliefGraph;
use citadel_mem::{AtomInput, Embedder, KodamaEmbedder, MemoryEngine, MockEmbedder};

// Matches the query's MEANING (an off-by-one / boundary bug) but shares no
// content words with it.
const RELEVANT: &str = "the last element is dropped because the loop stops one index too soon";
// Shares the surface word "boundary" with the query but is otherwise unrelated.
const DECOY: &str = "the boundary wall in the back garden was repainted last spring";
const FILLER: &str = "lunch is served at noon in the building cafeteria";
const QUERY: &str = "how do I fix an off-by-one boundary bug";

/// Seed a fresh region with the three atoms (as `evidence`, which `recall_relevant`
/// admits) and return the ranked recall for QUERY: (text, relevance), best first.
fn ranked_recall(embedder: Arc<dyn Embedder>) -> Vec<(String, f32)> {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        DatabaseBuilder::new(dir.path().join("m.db"))
            .passphrase(b"recall-quality")
            .argon2_profile(Argon2Profile::Iot)
            .create()
            .unwrap(),
    );
    let eng = Arc::new(MemoryEngine::open(db).unwrap());
    eng.create_region("agent", embedder).unwrap();
    for t in [RELEVANT, DECOY, FILLER] {
        eng.remember("agent", AtomInput::new("evidence", t))
            .unwrap();
    }
    let graph = BeliefGraph::new(eng, "agent");
    graph
        .recall_relevant(QUERY, 3)
        .unwrap()
        .into_iter()
        .map(|h| (h.text, h.relevance.expect("recall results carry relevance")))
        .collect()
}

#[test]
#[ignore = "needs CITADEL_EMBEDDER_DIR (a local e5-large dir)"]
fn semantic_recall_surfaces_meaning_that_word_overlap_misses() {
    let dir = std::env::var("CITADEL_EMBEDDER_DIR")
        .expect("set CITADEL_EMBEDDER_DIR to a local e5-large dir");

    let semantic = ranked_recall(Arc::new(
        KodamaEmbedder::e5_large(&dir).expect("load e5-large"),
    ));
    let mock = ranked_recall(Arc::new(MockEmbedder::new(64)));

    eprintln!("[recall-quality] query: {QUERY:?}");
    eprintln!("[recall-quality] e5-large ranking:");
    for (t, s) in &semantic {
        eprintln!("    {s:.4}  {t:?}");
    }
    eprintln!("[recall-quality] mock ranking:");
    for (t, s) in &mock {
        eprintln!("    {s:.4}  {t:?}");
    }

    assert_eq!(
        semantic[0].0, RELEVANT,
        "e5-large must rank the MEANING-relevant memory first; got {:?}",
        semantic[0].0
    );
    assert_ne!(
        mock[0].0, RELEVANT,
        "the word-overlap baseline must NOT surface the meaning-relevant memory \
         (it is fooled by the shared word 'boundary'); got {:?}",
        mock[0].0
    );
}
