//! The C. auris in Michigan smoke journey (the original's tests/smoke) on the same synthetic rows: every
//! number below is made up and traceable to fixtures/lake_input.

use std::path::PathBuf;
use std::sync::OnceLock;

use hdr_query::Engine;

fn engine() -> &'static Engine {
    static E: OnceLock<Engine> = OnceLock::new();
    E.get_or_init(|| {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let reg =
            hdr_registry::load_registry(&base.join("crates/hdr-registry/tests/fixtures")).unwrap();
        let lake = std::env::temp_dir().join(format!("hdr-query-journey-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&lake);
        for id in ["cdc_nndss_weekly", "census_county_pop"] {
            let ds = reg.get(id).unwrap();
            let bytes =
                std::fs::read(base.join(format!("fixtures/lake_input/{id}.ndjson"))).unwrap();
            hdr_store::snapshot::refresh_from_ndjson(
                &lake,
                ds,
                &ds.entry.source.api_url,
                &bytes,
                hdr_store::Utc(1_797_760_800_000_000),
            )
            .unwrap();
        }
        Engine::new(reg, lake)
    })
}

fn places(p: &[&str]) -> Vec<String> {
    p.iter().map(|s| s.to_string()).collect()
}

#[test]
fn clinical_and_screening_are_separate_series_read_at_year_end() {
    let a = engine()
        .get_series(
            "Candida auris, clinical",
            &places(&["Michigan"]),
            Some(2024),
            Some(2024),
            None,
        )
        .unwrap();
    assert_eq!(a.rows.len(), 1, "{:#?}", a.rows);
    let r = &a.rows[0];
    assert_eq!(
        (r.place.as_str(), r.year.as_str(), r.value),
        ("MICHIGAN", "2024", Some(21.0))
    );
    assert_eq!(r.read_at.as_deref(), Some("week 52"));
    let re = r.restatement.as_ref().unwrap();
    assert_eq!(re.value, Some(23.0));
    let s = engine()
        .get_series(
            "Candida auris, screening",
            &places(&["Michigan"]),
            Some(2024),
            Some(2024),
            None,
        )
        .unwrap();
    assert_eq!(s.rows[0].value, Some(57.0));
    assert_eq!(s.rows[0].restatement.as_ref().unwrap().value, Some(60.0));
}

#[test]
fn a_flag_stays_a_flag() {
    let a = engine()
        .get_series(
            "Candida auris, clinical",
            &places(&["Ohio"]),
            Some(2024),
            Some(2024),
            None,
        )
        .unwrap();
    let r = &a.rows[0];
    assert_eq!(r.value, None, "never a 0 in place of U");
    assert_eq!(r.flag.as_deref(), Some("U"));
    assert_eq!(r.flag_meaning.as_deref(), Some("unavailable"));
    // Measles imported 2024 is '-' all year: no reported cases, shown as published, not 0.
    let m = engine()
        .get_series(
            "Measles, Imported",
            &places(&["Michigan"]),
            Some(2024),
            Some(2024),
            None,
        )
        .unwrap();
    assert_eq!(
        (m.rows[0].value, m.rows[0].flag.as_deref()),
        (None, Some("-"))
    );
}

#[test]
fn total_rows_are_never_a_state() {
    let a = engine()
        .get_series("Candida auris, clinical", &[], Some(2024), Some(2024), None)
        .unwrap();
    assert!(a.rows.iter().all(|r| r.place != "TOTAL"), "{:#?}", a.rows);
    let us = a
        .rows
        .iter()
        .find(|r| r.place == "US RESIDENTS")
        .expect("the US RESIDENTS row, read by its own metric");
    assert_eq!(us.value, Some(400.0));
}

#[test]
fn every_answer_carries_provenance() {
    let a = engine()
        .get_series(
            "Candida auris, clinical",
            &places(&["Michigan"]),
            None,
            None,
            None,
        )
        .unwrap();
    let p = &a.provenance[0];
    assert_eq!(
        p.source_urls,
        vec!["https://data.cdc.gov/resource/x9gk-5huc.json".to_string()]
    );
    assert_eq!(p.raw_sha256[0].len(), 64);
    assert_eq!(p.retrieved_at, "2026-12-20T10:00:00+00:00");
    assert!(!p.contract_version.is_empty() && !p.snapshot_id.is_empty());
}

#[test]
fn rate_matches_the_smoke_journey() {
    let a = engine()
        .get_rate("Candida auris, clinical", 2024, &places(&["Michigan"]))
        .unwrap();
    let r = &a.rows[0];
    assert_eq!(r.count, Some(21.0));
    assert_eq!(r.population, Some(1_000_000.0));
    let round = |x: f64, d: i32| (x * 10f64.powi(d)).round() / 10f64.powi(d);
    assert_eq!(round(r.rate.unwrap(), 2), 2.1);
    assert_eq!(round(r.lower.unwrap(), 2), 1.3);
    assert_eq!(round(r.upper.unwrap(), 2), 3.21);
    assert_eq!(
        a.provenance.len(),
        2,
        "the count's source and the population's"
    );
    let s = engine()
        .get_rate("Candida auris, screening", 2024, &places(&["Michigan"]))
        .unwrap();
    assert_eq!(round(s.rows[0].rate.unwrap(), 2), 5.7);
    assert!(s.rows[0].notes.iter().any(|n| n.contains("not incidence")));
    let o = engine()
        .get_rate("Candida auris, clinical", 2024, &places(&["Ohio"]))
        .unwrap();
    assert_eq!(o.rows[0].rate, None);
}

#[test]
fn unknown_conditions_refuse_in_plain_words() {
    let e = engine()
        .get_series("candida", &[], None, None, None)
        .unwrap_err();
    assert_eq!(e.code, "unknown_condition");
    assert!(
        e.message.contains("Close spellings") && e.message.contains("Candida auris, clinical"),
        "{}",
        e.message
    );
    assert!(engine()
        .describe_dataset("nope")
        .unwrap_err()
        .message
        .contains("list_sources"));
    let nl = engine().get_series(
        "Influenza-like illness",
        &[],
        None,
        None,
        Some("cdc_fluview_ilinet"),
    );
    assert!(nl.is_err() || nl.unwrap().notes.iter().any(|n| n.contains("isn't loaded")));
}

#[test]
fn sql_subset_runs_guarded() {
    let a = engine().query_sql("SELECT states, sum(m3) AS ytd FROM cdc_nndss_weekly WHERE label = 'Candida auris, clinical' AND year = 2024 GROUP BY states ORDER BY ytd DESC").unwrap();
    assert_eq!(a.columns, vec!["states", "ytd"]);
    assert_eq!(
        a.rows[0],
        vec![serde_json::json!("TOTAL"), serde_json::json!(401)]
    );
    assert!(
        a.sql.contains("LIMIT"),
        "the guard adds the row limit: {}",
        a.sql
    );
    assert_eq!(
        engine()
            .query_sql("DROP TABLE cdc_nndss_weekly")
            .unwrap_err()
            .code,
        "not_select"
    );
    assert_eq!(
        engine()
            .query_sql(
                "SELECT * FROM census_county_pop a JOIN cdc_nndss_weekly b ON a.year = b.year"
            )
            .unwrap_err()
            .code,
        "undeclared_join"
    );
    let c = engine()
        .query_sql("SELECT count(*) AS n FROM census_county_pop")
        .unwrap();
    assert_eq!(c.rows, vec![vec![serde_json::json!(2)]]);
}

#[test]
fn listing_and_describing() {
    let l = engine().list_sources();
    assert_eq!(l.len(), 4);
    assert!(l
        .iter()
        .any(|s| s["source_id"] == "cdc_nndss_weekly" && s["loaded"] == true));
    let d = engine().describe_dataset("cdc_nndss_weekly").unwrap();
    assert!(d["condition_labels"]
        .as_array()
        .unwrap()
        .iter()
        .any(|x| x == "Candida auris, clinical"));
    assert_eq!(
        engine().provenance("census_county_pop").unwrap().row_count,
        2
    );
}
