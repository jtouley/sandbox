use criterion::{black_box, criterion_group, criterion_main, Criterion};
use hdr_sqlguard::{guard_sql, Catalogue};

fn bench(c: &mut Criterion) {
    let cat = Catalogue::new(
        [
            ("deaths", &["state", "year", "cause", "deaths"][..]),
            ("pop", &["state", "year", "population"][..]),
            ("vax", &["state", "year", "rate"][..]),
        ],
        [("deaths", "pop")],
    );
    let simple =
        "SELECT state, sum(deaths) AS n FROM deaths GROUP BY state ORDER BY n DESC LIMIT 10";
    let cte = "WITH t AS (SELECT state, year FROM pop) SELECT t.state, count(*) FROM t JOIN deaths d ON d.state = t.state AND d.year = t.year GROUP BY ALL";
    let refused = "SELECT d.state FROM deaths d, vax v WHERE d.state = v.state";
    c.bench_function("guard: group by", |b| {
        b.iter(|| guard_sql(black_box(simple), &cat, Some(100)))
    });
    c.bench_function("guard: cte join", |b| {
        b.iter(|| guard_sql(black_box(cte), &cat, Some(100)))
    });
    c.bench_function("guard: undeclared join (refused)", |b| {
        b.iter(|| guard_sql(black_box(refused), &cat, Some(100)))
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
