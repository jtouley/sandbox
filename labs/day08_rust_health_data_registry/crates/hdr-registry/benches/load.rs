use std::path::PathBuf;

use criterion::{criterion_group, criterion_main, Criterion};

fn root() -> PathBuf {
    // HDR_ORIGINAL points at a checkout of the original repo; else the four copied fixtures.
    std::env::var_os("HDR_ORIGINAL")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures"))
}

fn bench(c: &mut Criterion) {
    let root = root();
    c.bench_function("load_registry", |b| {
        b.iter(|| hdr_registry::load_registry(&root).expect("loads"))
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
