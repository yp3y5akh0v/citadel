#![cfg(feature = "kodama-embed")]

use citadel_mem::{
    CrossEncoder, CrossEncoderConfig, Device, KodamaEmbedder, KodamaEmbedderConfig, Reranker,
};
use serde_json::{json, Value};
use std::{fs, process::Command};

const CASE: &str = "CITADEL_CUDA_ORDER_CHILD";
const OUTPUT: &str = "CITADEL_CUDA_ORDER_OUTPUT";
const TEST: &str = concat!(
    module_path!(),
    "::cross_encoder_scores_are_independent_of_constructor_order"
);

fn child(case: &str) {
    match case {
        "standalone" => {}
        "after_embedder" => {
            let directory = std::env::var("CITADEL_EMBEDDER_DIR")
                .expect("CITADEL_EMBEDDER_DIR must name a local e5-large-v1 model");
            let cfg = KodamaEmbedderConfig::e5_large().with_device(Device::Cuda(0));
            drop(KodamaEmbedder::from_dir(directory, cfg).unwrap());
        }
        _ => panic!("unknown constructor-order child case"),
    }
    let directory = std::env::var("CITADEL_RERANKER_DIR")
        .expect("CITADEL_RERANKER_DIR must name a local ms-marco-MiniLM-L-6-v2 model");
    let cfg = CrossEncoderConfig::ms_marco_minilm_l6().with_device(Device::Cuda(0));
    let reranker = CrossEncoder::from_dir(directory, cfg).unwrap();
    let passages = [
        "Maya took the train to Boston to attend a jazz concert.",
        "The red bicycle was repaired in the garage yesterday.",
        "Sam planted tomatoes in the garden before the rain.",
        "Maya bought two tickets for the evening concert in Boston.",
    ];
    let queries = ["Where did Maya travel?", "What did Sam plant?"];
    let scores = queries
        .iter()
        .map(|query| reranker.rerank(query, &passages).unwrap())
        .collect::<Vec<_>>();
    assert!(scores
        .iter()
        .all(|row| row.len() == passages.len() && row.iter().all(|score| score.is_finite())));
    let bits = scores
        .iter()
        .map(|row| row.iter().map(|score| score.to_bits()).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let ranks = scores
        .iter()
        .map(|row| {
            let mut order = (0..row.len()).collect::<Vec<_>>();
            order.sort_by(|&a, &b| row[b].total_cmp(&row[a]).then(a.cmp(&b)));
            order
        })
        .collect::<Vec<_>>();
    let receipt = json!({"case":case,"pid":std::process::id(),"score_bits":bits,"rankings":ranks});
    fs::write(
        std::env::var(OUTPUT).expect("child output path"),
        serde_json::to_vec(&receipt).unwrap(),
    )
    .unwrap();
}

/// Requires a GPU and local assets. Each child is a fresh process, so the cross-encoder is
/// either the first model on the device or follows an embedder.
#[test]
#[ignore = "requires CUDA, CITADEL_EMBEDDER_DIR and CITADEL_RERANKER_DIR local models"]
fn cross_encoder_scores_are_independent_of_constructor_order() {
    match std::env::var(CASE) {
        Ok(case) => return child(&case),
        Err(std::env::VarError::NotPresent) => {}
        Err(error) => panic!("invalid child case: {error}"),
    }
    let temporary = tempfile::tempdir().unwrap();
    let executable = std::env::current_exe().unwrap();
    let mut results = Vec::new();
    let mut failed = Vec::new();
    for case in ["standalone", "after_embedder"] {
        let output_path = temporary.path().join(format!("{case}.json"));
        let output = Command::new(&executable)
            .args([
                "--exact",
                // libtest names a test by its path inside the crate.
                TEST.split_once("::").unwrap().1,
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CASE, case)
            .env(OUTPUT, &output_path)
            .output()
            .unwrap();
        if output_path.exists() {
            let result: Value = serde_json::from_slice(&fs::read(&output_path).unwrap()).unwrap();
            println!("CUDA constructor-order receipt: {result}");
            results.push(result);
        }
        if !output.status.success() {
            failed.push(format!(
                "{case}: {}\n{}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    assert_eq!(results.len(), 2);
    assert_ne!(results[0]["pid"], std::process::id());
    assert_ne!(results[1]["pid"], std::process::id());
    assert_eq!(results[0]["score_bits"], results[1]["score_bits"]);
    assert_eq!(results[0]["rankings"], results[1]["rankings"]);
}
