use citadel_sql::Connection;
use criterion::{BenchmarkId, Criterion};

use super::common::*;

const KEYS: i64 = 64;
const ROWS: i64 = 100_000;

/// `KEYS` ids spread over the table. Each `shift` is another list, so no statement repeats
/// and a remembered result cannot answer one.
fn statement(shift: i64) -> String {
    let ids = (0..KEYS)
        .map(|i| ((i * ROWS / KEYS + 7 + shift) % ROWS).to_string())
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT * FROM t WHERE id IN ({ids})")
}

pub fn bench(c: &mut Criterion) {
    let mut g = c.benchmark_group("in_list");

    let cdir = tempfile::tempdir().unwrap();
    let cdb = citadel_db(cdir.path());
    let cc = Connection::open(&cdb).unwrap();
    citadel_100k(&cc);

    let sdir = tempfile::tempdir().unwrap();
    let sc = sqlite_db(sdir.path());
    sqlite_100k(&sc);

    let mut ci = 0i64;
    g.bench_function(BenchmarkId::new("citadel", ""), |b| {
        b.iter(|| {
            ci += 1;
            cc.query(&statement(ci)).unwrap()
        });
    });
    let mut si = 0i64;
    g.bench_function(BenchmarkId::new("sqlite", ""), |b| {
        b.iter(|| {
            si += 1;
            let mut ss = sc.prepare(&statement(si)).unwrap();
            sqlite_collect_stmt(&mut ss)
        });
    });
    g.finish();
}
