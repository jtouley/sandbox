//! Ported from tests/test_sql_guard.py (limits, regeneration, signed stars, names) and fuzz/fuzz_sql_guard.py's
//! property, run here with proptest over the original's fuzz corpus and generated text.

use hdr_sqlguard::{guard_sql, names, Catalogue, GuardedQuery, SqlRefused};
use proptest::prelude::*;
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;

fn harness() -> Catalogue {
    Catalogue::new(
        [
            ("deaths", &["state", "year", "cause", "deaths"][..]),
            ("pop", &["state", "year", "population"][..]),
            ("vax", &["state", "year", "rate"][..]),
        ],
        [("deaths", "pop")],
    )
}

fn guard(sql: &str, max_rows: Option<u64>) -> Result<GuardedQuery, SqlRefused> {
    guard_sql(sql, &harness(), max_rows)
}

#[test]
fn limit_injected_or_clamped() {
    for (sql, expected) in [
        ("SELECT state FROM deaths", 100),
        ("SELECT state FROM deaths LIMIT 10", 10),
        ("SELECT state FROM deaths LIMIT 100000", 100),
        ("SELECT state FROM deaths UNION SELECT state FROM pop", 100),
        (
            "SELECT state FROM deaths UNION SELECT state FROM pop LIMIT 7",
            7,
        ),
    ] {
        let q = guard(sql, Some(100)).unwrap();
        assert_eq!(q.limit, Some(expected), "{sql}");
        assert!(q.sql.ends_with(&format!("LIMIT {expected}")), "{}", q.sql);
    }
}

#[test]
fn no_row_limit_keeps_a_limit_as_written() {
    let every = guard("SELECT state FROM deaths", None).unwrap();
    assert_eq!(
        (every.sql.as_str(), every.limit),
        ("SELECT state FROM deaths", None)
    );
    let kept = guard("SELECT state FROM deaths LIMIT 9000", None).unwrap();
    assert!(kept.sql.ends_with("LIMIT 9000") && kept.limit == Some(9000));
}

#[test]
fn regenerates_sql_without_comments() {
    let q = guard("SELECT /* hidden */ state -- note\nFROM deaths", Some(5000)).unwrap();
    assert_eq!(q.sql, "SELECT state FROM deaths LIMIT 5000");
}

#[test]
fn limit_inside_subquery_is_untouched() {
    let q = guard(
        "SELECT * FROM (SELECT state FROM deaths LIMIT 3) AS s",
        Some(50),
    )
    .unwrap();
    assert!(
        q.sql.contains("LIMIT 3") && q.sql.ends_with("LIMIT 50"),
        "{}",
        q.sql
    );
}

#[test]
fn signed_star_refused() {
    for sql in [
        "SELECT -*-6",
        "SELECT -* - 6 FROM deaths",
        "SELECT ~* FROM deaths",
    ] {
        assert!(guard(sql, Some(10)).is_err(), "{sql}");
    }
}

#[test]
fn statement_word_as_name_refused_but_quoted_is_ordinary() {
    for sql in [
        "SELECT 1 COPY",
        "SELECT 1 AS drop",
        "SELECT state AS attach FROM vax",
    ] {
        assert_eq!(
            guard(sql, Some(10)).unwrap_err().code,
            "forbidden_construct",
            "{sql}"
        );
    }
    for word in ["update", "load", "delete", "copy"] {
        let q = guard(&format!("SELECT state AS \"{word}\" FROM deaths"), Some(10)).unwrap();
        assert!(q.sql.contains(&format!("\"{word}\"")));
    }
}

#[test]
fn function_names_refused_as_aliases_unquoted_allowed_quoted() {
    for f in [
        "read_csv",
        "glob",
        "getenv",
        "duckdb_settings",
        "pragma_version",
    ] {
        assert_eq!(
            guard(&format!("SELECT state AS {f} FROM deaths"), Some(10))
                .unwrap_err()
                .code,
            "forbidden_construct"
        );
        assert!(guard(&format!("SELECT state AS \"{f}\" FROM deaths"), Some(10)).is_ok());
    }
}

#[test]
fn unknown_functions_refused() {
    for f in [
        "totally_new_function",
        "made_up",
        "my_udf",
        "getenv",
        "read_parquet",
    ] {
        assert!(
            guard(&format!("SELECT {f}('x') FROM deaths"), Some(10)).is_err(),
            "{f}"
        );
    }
}

#[test]
fn growth_is_bounded() {
    let big = format!("SELECT {} FROM deaths", vec!["state"; 300].join(" || "));
    assert_eq!(guard(&big, Some(10)).unwrap_err().code, "too_large");
    assert_eq!(
        guard("SELECT lpad(state, 100000, 'x') FROM deaths", Some(10))
            .unwrap_err()
            .code,
        "too_large"
    );
    assert!(guard("SELECT lpad(state, 10, 'x') FROM deaths", Some(10)).is_ok());
    assert_eq!(
        guard("SELECT string_agg(state, ',') FROM deaths", Some(10))
            .unwrap_err()
            .code,
        "too_large"
    );
    assert_eq!(
        guard(
            "WITH RECURSIVE t AS (SELECT 1 AS n) SELECT n FROM t",
            Some(10)
        )
        .unwrap_err()
        .code,
        "too_large"
    );
    assert_eq!(
        guard("SELECT max(deaths, 3) FROM deaths", Some(10))
            .unwrap_err()
            .code,
        "too_large"
    );
    assert_eq!(
        guard("SELECT levenshtein(state, 'x') FROM deaths", Some(10))
            .unwrap_err()
            .code,
        "slow_function"
    );
}

#[test]
fn missing_as_before_a_date_part_word_is_explained() {
    let e = guard("SELECT count(*) weeks FROM deaths", Some(10)).unwrap_err();
    assert_eq!(e.code, "parse_error");
    assert!(e.message.contains("write AS before it"), "{}", e.message);
    assert!(guard("SELECT count(*) AS weeks FROM deaths", Some(10)).is_ok());
}

/// The fuzz harness's property: refused, or one query that reads only catalogued tables, through declared
/// joins only, ending in a LIMIT no larger than the cap.
fn property_holds(text: &str) -> Result<(), String> {
    let Ok(q) = guard(text, Some(100)) else {
        return Ok(());
    };
    let parsed = Parser::parse_sql(&DuckDbDialect {}, &q.sql)
        .map_err(|e| format!("regenerated SQL does not parse: {e}"))?;
    if parsed.len() != 1 || !matches!(parsed[0], sqlparser::ast::Statement::Query(_)) {
        return Err(format!("not one query: {}", q.sql));
    }
    if q.limit.is_none_or(|l| l > 100) {
        return Err(format!("limit {:?}", q.limit));
    }
    if q.tables.contains("deaths") && q.tables.contains("vax")
        || q.tables.contains("pop") && q.tables.contains("vax")
    {
        return Err(format!("undeclared join accepted: {}", q.sql));
    }
    let lower = q.sql.to_lowercase();
    for f in names::FUNCTION_NAMES {
        if lower.contains(&format!("{f}(")) {
            return Err(format!("{f} accepted: {}", q.sql));
        }
    }
    Ok(())
}

#[test]
fn fuzz_corpus_holds_the_property() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/corpus");
    let mut n = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let text = std::fs::read_to_string(entry.unwrap().path()).unwrap();
        property_holds(&text).unwrap();
        n += 1;
    }
    assert_eq!(n, 12);
}

fn token() -> impl Strategy<Value = String> {
    prop::sample::select(vec![
        "SELECT", "FROM", "WHERE", "deaths", "pop", "vax", "state", "year", "*", ",", "(", ")",
        "JOIN", "ON", "=", "UNION", "ALL", "LIMIT", "10", "'x'", "getenv", "read_csv", "COPY",
        "TO", ";", "WITH", "t", "AS", "count", "sum", "GROUP", "BY", "ORDER", "--", "/*", "*/",
        "||", "-", "~", "$1", "?", "DROP", "ATTACH", "d", ".",
    ])
    .prop_map(str::to_string)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn token_soup_never_breaks_the_property(tokens in prop::collection::vec(token(), 1..25)) {
        let text = tokens.join(" ");
        prop_assert!(property_holds(&text).is_ok(), "{}: {:?}", text, property_holds(&text));
    }

    #[test]
    fn arbitrary_text_is_refused_or_safe(text in "\\PC{0,200}") {
        prop_assert!(property_holds(&text).is_ok());
    }

    #[test]
    fn forbidden_functions_never_accepted(f in prop::sample::select(names::FUNCTION_NAMES.to_vec())) {
        for sql in [format!("SELECT {f}('x')"), format!("SELECT * FROM {f}('x')"), format!("SELECT state FROM deaths WHERE {f}('x') = 1")] {
            prop_assert!(guard(&sql, Some(10)).is_err(), "{}", sql);
        }
    }
}

/// Found by the bench's parity run against the original (bench/gen_queries.py): a join with no ON or USING, and a
/// field read from a struct value, were accepted here and refused there.
#[test]
fn parity_regressions() {
    for (sql, code) in [
        (
            "SELECT deaths.state AS s FROM deaths JOIN pop",
            "parse_error",
        ),
        (
            "SELECT deaths.state AS s FROM deaths LEFT JOIN pop",
            "parse_error",
        ),
        ("SELECT {'a': 1}.a AS b FROM deaths", "forbidden_construct"),
    ] {
        assert_eq!(guard(sql, Some(100)).unwrap_err().code, code, "{sql}");
    }
    for sql in [
        "SELECT deaths.state AS s FROM deaths CROSS JOIN pop",
        "SELECT deaths.state AS s FROM deaths JOIN pop USING (state)",
        "SELECT [1, 2][1] AS a FROM deaths",
    ] {
        assert!(guard(sql, Some(100)).is_ok(), "{sql}");
    }
}
