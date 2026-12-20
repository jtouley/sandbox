use criterion::{black_box, criterion_group, criterion_main, Criterion};
use hdr_stats::*;

fn bench(c: &mut Criterion) {
    c.bench_function("poisson_exact_ci(21)", |b| {
        b.iter(|| poisson_exact_ci(black_box(21), 0.95))
    });
    c.bench_function("poisson_exact_ci(5000)", |b| {
        b.iter(|| poisson_exact_ci(black_box(5000), 0.95))
    });
    let years = [2015.0, 2016.0, 2017.0, 2018.0, 2019.0, 2020.0];
    let counts = [40.0, 44.0, 47.0, 55.0, 58.0, 61.0];
    c.bench_function("poisson_trend(6 points)", |b| {
        b.iter(|| poisson_trend(black_box(&years), &counts, None, 0.95))
    });
    let w = us2000_weights_11();
    let counts11 = [3u64, 1, 4, 10, 20, 31, 45, 52, 60, 70, 40];
    let pops11 = [
        1.2e4, 5e4, 1.3e5, 1.4e5, 1.4e5, 1.6e5, 1.3e5, 9e4, 6e4, 4e4, 1.5e4,
    ];
    c.bench_function("direct_standardize(11 groups)", |b| {
        b.iter(|| direct_standardize(black_box(&counts11), &pops11, &w, 1e5, 0.95))
    });
    c.bench_function("rate_ratio_exact(3,12)", |b| {
        b.iter(|| rate_ratio_exact(black_box(3), 4e4, 12, 1e5, 0.95))
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
