//! The original's guard test cases (tests/test_sql_guard.py, every guard-only parametrized query), each with the
//! verdict the Python guard gives it, extracted by bench/py_sqlguard.py. The Rust guard must accept exactly what
//! the Python accepts and refuse what it refuses; the refusal code must match too, except for the few cases
//! listed in KNOWN_CODE_DIFFERENCES, each explained.

use hdr_sqlguard::{guard_sql, Catalogue};
use serde_json::Value;

pub fn harness() -> Catalogue {
    Catalogue::new(
        [
            ("deaths", &["state", "year", "cause", "deaths"][..]),
            ("pop", &["state", "year", "population"][..]),
            ("vax", &["state", "year", "rate"][..]),
        ],
        [("deaths", "pop")],
    )
}

/// (sql prefix, python code, rust code, why).
const KNOWN_CODE_DIFFERENCES: &[(&str, &str, &str, &str)] = &[
    // sqlparser's DuckDB dialect has no grammar for these modifiers, so they fail to parse; DuckDB and sqlglot
    // parse them and the Python refuses the modifier by name. Refused either way.
    (
        "SELECT state FROM deaths LIMIT 10 PERCENT",
        "bad_limit",
        "parse_error",
        "no LIMIT ... PERCENT grammar",
    ),
    (
        "SELECT * FROM deaths TABLESAMPLE",
        "forbidden_construct",
        "parse_error",
        "no TABLESAMPLE n% grammar",
    ),
    (
        "SELECT * FROM deaths USING SAMPLE",
        "forbidden_construct",
        "parse_error",
        "no USING SAMPLE grammar",
    ),
    (
        "SELECT * FROM deaths AT (VERSION",
        "forbidden_construct",
        "parse_error",
        "no AT (VERSION => ...) grammar",
    ),
];

#[test]
fn every_python_test_case_gets_the_same_verdict() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("python_cases.json")).unwrap();
    let cat = harness();
    let mut verdict_mismatch = Vec::new();
    let mut code_mismatch = Vec::new();
    for c in &cases {
        let sql = c["sql"].as_str().unwrap();
        let want_ok = c["accepted"].as_bool().unwrap();
        let want_code = c["code"].as_str();
        let got = guard_sql(sql, &cat, Some(5000));
        let short: String = sql.chars().take(90).collect();
        match (&got, want_ok) {
            (Ok(_), true) => {}
            (Err(e), false) if Some(e.code) == want_code => {}
            (Err(e), false) => {
                if !KNOWN_CODE_DIFFERENCES
                    .iter()
                    .any(|k| sql.starts_with(k.0) && Some(k.1) == want_code && k.2 == e.code)
                {
                    code_mismatch.push(format!("{short:?}: python {want_code:?}, rust {}", e.code));
                }
            }
            (Ok(q), false) => verdict_mismatch.push(format!(
                "{short:?}: python refused {want_code:?}, rust accepted as {}",
                q.sql
            )),
            (Err(e), true) => verdict_mismatch.push(format!(
                "{short:?}: python accepted, rust refused {} ({})",
                e.code, e.message
            )),
        }
    }
    let report = format!(
        "{} cases; verdict mismatches: {}\n{}\ncode mismatches: {}\n{}",
        cases.len(),
        verdict_mismatch.len(),
        verdict_mismatch.join("\n"),
        code_mismatch.len(),
        code_mismatch.join("\n")
    );
    assert!(
        verdict_mismatch.is_empty() && code_mismatch.is_empty(),
        "{report}"
    );
}
