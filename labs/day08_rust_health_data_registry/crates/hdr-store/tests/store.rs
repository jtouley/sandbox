use std::net::IpAddr;
use std::path::{Path, PathBuf};

use hdr_store::guard::{is_public_address, validate_url};
use hdr_store::lake::{
    self, latest_snapshot, raw_problem, write_raw, Attempt, FetchLog, RawFetch, Utc,
};
use hdr_store::robots::Robots;
use hdr_store::socrata::{self, Getter};
use hdr_store::staging::{self, Cell};
use hdr_store::FetchRefused;
use serde_json::{json, Map, Value};

fn scratch(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("hdr-store-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn registry() -> hdr_registry::Registry {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../hdr-registry/tests/fixtures");
    hdr_registry::load_registry(&root).unwrap()
}

const HOSTS: &[&str] = &["data.cdc.gov"];

#[test]
fn urls_like_the_original() {
    let ok = validate_url("https://data.cdc.gov/resource/x.json?$limit=5", HOSTS).unwrap();
    assert_eq!(ok.host, "data.cdc.gov");
    assert_eq!(ok.target, "/resource/x.json?$limit=5");
    assert_eq!(
        validate_url("https://DATA.cdc.gov", HOSTS).unwrap().target,
        "/"
    );
    assert_eq!(
        validate_url("https://data.cdc.gov:443/a", HOSTS)
            .unwrap()
            .host,
        "data.cdc.gov"
    );
    let code = |u: &str| validate_url(u, HOSTS).unwrap_err().code;
    assert_eq!(code(""), "invalid_url");
    assert_eq!(code("   "), "invalid_url");
    assert_eq!(code("http://data.cdc.gov/"), "insecure_scheme");
    assert_eq!(code("ftp://data.cdc.gov/"), "insecure_scheme");
    assert_eq!(code("https://evil.example/"), "host_not_allowed");
    assert_eq!(
        code("https://data.cdc.gov.evil.example/"),
        "host_not_allowed"
    );
    assert_eq!(code("https://user:pw@data.cdc.gov/"), "invalid_url");
    assert_eq!(code("https://data.cdc.gov:8443/"), "invalid_url");
    assert_eq!(code("https://data.cdc.gov/a b"), "invalid_url");
    assert_eq!(code("https://data.cdc.gov/\x7f"), "invalid_url");
    assert_eq!(code("https:///path"), "invalid_url");
    assert_eq!(
        code(&format!("https://data.cdc.gov/{}", "a".repeat(5000))),
        "invalid_url"
    );
    assert_eq!(code("https://[::1/"), "invalid_url");
    assert_eq!(code("https://data.cdc.gov:99999/"), "invalid_url");
    // Found by the bench parity run: urlsplit splits the port at the first colon, and reads no scheme here.
    assert_eq!(code("https://data.cdc.gov:443:443/a"), "invalid_url");
    assert_eq!(code("//data.cdc.gov/a"), "insecure_scheme");
}

#[test]
fn addresses_like_the_original() {
    let public = [
        "52.206.140.205",
        "8.8.8.8",
        "1.1.1.1",
        "2606:4700::1111",
        "::ffff:8.8.8.8",
        "64:ff9b::808:808",
        "64:ff9b:1::808:808",
    ];
    let blocked = [
        "127.0.0.1",
        "10.1.2.3",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "0.0.0.0",
        "192.0.0.9",
        "192.0.2.1",
        "198.18.0.1",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "::1",
        "::",
        "::ffff:127.0.0.1",
        "::127.0.0.1",
        "64:ff9b::7f00:1",
        "2002:808:808::1",
        "2001::1",
        "2001:db8::1",
        "fc00::1",
        "fe80::1",
        "ff02::1",
        "3fff::1",
        "100::1",
    ];
    for ip in public {
        assert!(
            is_public_address(ip.parse::<IpAddr>().unwrap()),
            "{ip} should be public"
        );
    }
    for ip in blocked {
        assert!(
            !is_public_address(ip.parse::<IpAddr>().unwrap()),
            "{ip} should be refused"
        );
    }
}

#[test]
fn raw_objects_are_rehashed_when_reused() {
    let lake = scratch("raw");
    let f = RawFetch::new("https://data.cdc.gov/a", b"hello".to_vec(), Utc(0));
    write_raw(&lake, std::slice::from_ref(&f)).unwrap();
    assert!(raw_problem(&lake, &f.sha256).is_none());
    std::fs::write(lake.join("raw").join(&f.sha256), b"edited").unwrap();
    assert!(raw_problem(&lake, &f.sha256)
        .unwrap()
        .contains("no longer holds"));
    assert!(write_raw(&lake, std::slice::from_ref(&f)).is_err());
    assert!(raw_problem(&lake, "../etc/passwd")
        .unwrap()
        .contains("not a sha256"));
    let mut bad = f.clone();
    bad.content = b"other".to_vec();
    assert!(write_raw(&scratch("raw2"), &[bad]).is_err());
}

#[test]
fn times_format_like_python() {
    assert_eq!(Utc(0).isoformat(), "1970-01-01T00:00:00+00:00");
    let t = Utc(1_797_760_800_123_456); // 2026-12-20T10:00:00.123456Z
    assert_eq!(t.isoformat(), "2026-12-20T10:00:00.123456+00:00");
    assert_eq!(t.compact(), "20261220T100000Z");
}

#[test]
fn fetch_log_rows_match_the_original() {
    let lake = scratch("log");
    let log = FetchLog::new(&lake, "cdc_nndss_weekly");
    let when = Utc(1_797_760_800_000_000);
    log.record(
        "https://data.cdc.gov/a",
        when,
        &Attempt {
            ok: true,
            http_status: Some(200),
            size: Some(5),
            sha256: Some("ab"),
            ..Default::default()
        },
    )
    .unwrap();
    log.record(
        "https://data.cdc.gov/b",
        when,
        &Attempt {
            error: Some("no"),
            code: Some("robots_disallowed"),
            ..Default::default()
        },
    )
    .unwrap();
    let text = std::fs::read_to_string(
        lake.join("fetch_log/source=cdc_nndss_weekly/run_date=2026-12-20.jsonl"),
    )
    .unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines[0],
        r#"{"source": "cdc_nndss_weekly", "url": "https://data.cdc.gov/a", "attempted_at": "2026-12-20T10:00:00+00:00", "status": "ok", "http_status": 200, "bytes": 5, "sha256": "ab", "error": null}"#
    );
    assert!(
        lines[1].ends_with(r#""error": "no", "code": "robots_disallowed"}"#),
        "{}",
        lines[1]
    );
}

#[test]
fn page_urls_match_the_original() {
    let fields: Vec<String> = [
        "year",
        "week",
        "states",
        "sort_order",
        "m4_flag",
        "m4",
        "m3_flag",
        "m3",
        "m2_flag",
        "m2",
        "m1_flag",
        "m1",
        "location2",
        "location1",
        "label",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    // The Python's page_url for the same inputs (adapters/socrata.py).
    assert_eq!(
        socrata::page_url("https://data.cdc.gov/resource/x9gk-5huc.json", 5, 0, Some(&fields)).unwrap(),
        "https://data.cdc.gov/resource/x9gk-5huc.json?%24select=%60label%60%2C%60location1%60%2C%60location2%60%2C%60m1%60%2C%60m1_flag%60%2C%60m2%60%2C%60m2_flag%60%2C%60m3%60%2C%60m3_flag%60%2C%60m4%60%2C%60m4_flag%60%2C%60sort_order%60%2C%60states%60%2C%60week%60%2C%60year%60&%24order=%3Aid&%24limit=5&%24offset=0"
    );
    assert_eq!(
        socrata::page_url(
            "https://h.gov/r/a.json?$where=year%3D2024&$limit=9&x=",
            5,
            10,
            None
        )
        .unwrap(),
        "https://h.gov/r/a.json?%24where=year%3D2024&%24order=%3Aid&%24limit=5&%24offset=10"
    );
    assert!(socrata::page_url("https://h.gov/a", 1, 0, Some(&["a`b".to_string()])).is_err());
}

#[test]
fn method_digest_matches_the_original() {
    // adapters.method_digest(cdc_nndss_weekly), computed by the Python at the time of the port.
    assert_eq!(
        socrata::method_digest(None),
        "2e05bf6c849088b9af9170edb92b538f585cafe491f1f15e0606b767988c2156"
    );
}

/// A mock publisher: answers page requests from a fixed table of rows, and records what was asked.
struct Mock {
    rows: Vec<Value>,
    asked: Vec<String>,
}

impl Getter for Mock {
    fn get(&mut self, url: &str) -> Result<RawFetch, FetchRefused> {
        validate_url(url, HOSTS)?;
        self.asked.push(url.to_string());
        let q = url.split_once('?').map(|x| x.1).unwrap_or("");
        let num = |k: &str| -> usize {
            q.split('&')
                .find_map(|p| p.strip_prefix(k))
                .and_then(|v| v.parse().ok())
                .unwrap_or(0)
        };
        let (limit, offset) = (num("%24limit="), num("%24offset="));
        let page: Vec<Value> = self.rows.iter().skip(offset).take(limit).cloned().collect();
        Ok(RawFetch::new(
            url,
            serde_json::to_vec(&page).unwrap(),
            Utc(1_797_760_800_000_000),
        ))
    }
}

fn nndss_rows(n: usize) -> Vec<Value> {
    (0..n)
        .map(|i| json!({"states": "MICHIGAN", "year": "2024", "week": (i + 1).to_string(), "label": "Candida auris, clinical", "m3": (i * 2).to_string(), "m3_flag": null, "nested": {"b": 1, "a": [2]}}))
        .collect()
}

#[test]
fn socrata_pages_never_overlap_and_stop_at_max_rows() {
    let mut m = Mock {
        rows: nndss_rows(7),
        asked: vec![],
    };
    let pages =
        socrata::pages("https://data.cdc.gov/resource/x.json", &mut m, None, &[], 3).unwrap();
    assert_eq!(
        pages.iter().map(|p| p.records.len()).collect::<Vec<_>>(),
        vec![3, 3, 1]
    );
    assert!(m.asked[1].contains("%24offset=3") && m.asked[2].contains("%24offset=6"));
    // Nested values are kept as their JSON text, keys sorted, as the Python's _flat does.
    assert_eq!(
        pages[0].records[0]["nested"],
        json!(r#"{"a": [2], "b": 1}"#)
    );
    let mut m = Mock {
        rows: nndss_rows(7),
        asked: vec![],
    };
    let pages = socrata::pages(
        "https://data.cdc.gov/resource/x.json",
        &mut m,
        Some(4),
        &[],
        3,
    )
    .unwrap();
    assert_eq!(pages.iter().map(|p| p.records.len()).sum::<usize>(), 4);
    assert!(m.asked[1].contains("%24limit=1"));
    // A page on a host the catalog doesn't name is refused before any request.
    let mut m = Mock {
        rows: vec![],
        asked: vec![],
    };
    assert!(socrata::pages("https://evil.example/x.json", &mut m, Some(1), &[], 3).is_err());
    assert!(m.asked.is_empty());
}

#[test]
fn robots_like_pythons_parser() {
    let r = Robots::parse("User-agent: *\nDisallow: /api/\nAllow: /api/views/\nCrawl-delay: 2\n\nUser-agent: health-data-registry\nDisallow: /private\n");
    // Each verdict is what CPython 3.13.18's RobotFileParser answers for the same file.
    let cases = [
        ("/api/x", true, false),
        ("/api/views/a.json", true, true),
        ("/private/a", false, true),
        ("/resource/a.json?$limit=5", true, true),
    ];
    for (path, ours, other) in cases {
        assert_eq!(r.can_fetch("health-data-registry", path), ours, "{path}");
        assert_eq!(
            r.can_fetch("other", path),
            other,
            "{path} for another agent"
        );
    }
    assert_eq!(r.crawl_delay("health-data-registry"), None);
    assert_eq!(r.crawl_delay("other"), Some(2.0));
    let g = Robots::parse("User-agent: *\nDisallow: /*.json$\nDisallow: /a*b\n");
    assert!(!g.can_fetch("x", "/r/a.json"));
    assert!(g.can_fetch("x", "/r/a.json?x=1"));
    assert!(!g.can_fetch("x", "/a-and-b"));
    assert!(g.can_fetch("x", "/robots.txt"));
    assert!(!Robots::from_status(403, "").can_fetch("x", "/"));
    assert!(Robots::from_status(404, "").can_fetch("x", "/"));
}

fn record(pairs: &[(&str, Option<&str>)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.map_or(Value::Null, |s| json!(s))))
        .collect()
}

#[test]
fn staging_keeps_flags_and_never_turns_a_dash_into_zero() {
    let reg = registry();
    let ds = reg.get("cdc_nndss_weekly").unwrap();
    let c = &ds.contract;
    let r = record(&[
        ("states", Some("OHIO")),
        ("year", Some("2024")),
        ("week", Some("52")),
        ("label", Some("Candida auris, clinical")),
        ("m3", None),
        ("m3_flag", Some("U")),
        ("location1", Some("OHIO")),
        ("location2", None),
        ("sort_order", Some("1")),
        ("m1", Some("0")),
        ("m1_flag", Some("-")),
        ("m2", Some("3")),
        ("m2_flag", None),
        ("m4", Some("2")),
        ("m4_flag", None),
    ]);
    let row = staging::stage_record(c, &r).unwrap();
    let idx = |n: &str| c.columns.iter().position(|x| x.name == n).unwrap();
    let flag_col = c
        .columns
        .iter()
        .find(|x| x.source_field == "m3_flag")
        .unwrap();
    assert_eq!(row[idx(&flag_col.name)], Cell::Text("U".into()));
    let num_col = c.columns.iter().find(|x| x.source_field == "m3").unwrap();
    assert_eq!(
        row[idx(&num_col.name)],
        Cell::Null,
        "an empty count stays empty, never 0"
    );
    let dash = c
        .columns
        .iter()
        .find(|x| x.source_field == "m1_flag")
        .unwrap();
    assert_eq!(
        row[idx(&dash.name)],
        Cell::Text("-".into()),
        "a '-' flag is kept as the publisher sent it"
    );
    let mut frac = r.clone();
    frac.insert("m2".into(), json!("1.5"));
    assert!(staging::stage_record(c, &frac)
        .unwrap_err()
        .0
        .contains("fraction"));
    let mut whole = r.clone();
    whole.insert("m2".into(), json!("31.0"));
    let m2 = c.columns.iter().find(|x| x.source_field == "m2").unwrap();
    assert_eq!(
        staging::stage_record(c, &whole).unwrap()[idx(&m2.name)],
        Cell::Int(31)
    );
}

#[test]
fn number_helpers() {
    assert_eq!(staging::ungroup("1,234,567", Some(",")), "1234567");
    assert_eq!(staging::ungroup("12,34", Some(",")), "12,34");
    assert_eq!(staging::ungroup("-1,234.5", Some(",")), "-1234.5");
    assert!(
        staging::plain_number(" 1e5 ")
            && staging::plain_number(".5")
            && !staging::plain_number("nan")
            && !staging::plain_number("1_000")
    );
    assert_eq!(
        staging::parse_timestamp("2024-01-06T00:00:00.000"),
        Some(19_728 * 86_400_000_000)
    );
    assert_eq!(
        staging::strptime("12/31/2025", "%m/%d/%Y"),
        staging::parse_timestamp("2025-12-31")
    );
    assert_eq!(staging::parse_timestamp("2025-02-30"), None);
}

fn snapshot_of(lake: &Path, rows: usize) -> hdr_store::Manifest {
    let reg = registry();
    let ds = reg.get("cdc_nndss_weekly").unwrap();
    let mut text = String::new();
    for i in 0..rows {
        text.push_str(&format!(
            r#"{{"states": "MICHIGAN", "year": "2024", "week": "{}", "label": "Candida auris, clinical", "location1": "MICHIGAN", "location2": "MICHIGAN", "sort_order": "1", "m1": "1", "m1_flag": null, "m2": "1", "m2_flag": null, "m3": "{}", "m3_flag": null, "m4": "1", "m4_flag": null}}"#,
            i + 1,
            i
        ));
        text.push('\n');
    }
    hdr_store::snapshot::refresh_from_ndjson(
        lake,
        ds,
        "https://data.cdc.gov/resource/x9gk-5huc.json",
        text.as_bytes(),
        Utc(1_797_760_800_000_000),
    )
    .unwrap()
}

#[test]
fn snapshots_are_content_addressed_and_latest_moves() {
    let lake = scratch("snap");
    let m = snapshot_of(&lake, 3);
    assert!(lake::is_snapshot_id(&m.snapshot_id), "{}", m.snapshot_id);
    assert!(m.snapshot_id.starts_with("20261220T100000Z-"));
    assert_eq!(m.row_count, 3);
    let (dir, latest) = latest_snapshot(&lake, "cdc_nndss_weekly").unwrap().unwrap();
    assert_eq!(latest, m);
    assert!(dir.ends_with(format!("run_date=2026-12-20/{}", m.snapshot_id)));
    assert_eq!(
        lake::sha256_file(&dir.join("data.parquet")).unwrap(),
        m.files["data.parquet"]
    );
    assert!(raw_problem(&lake, &m.raw_sha256[0]).is_none());
    // The same inputs give the same snapshot, never overwritten; other inputs a new one.
    assert_eq!(snapshot_of(&lake, 3).snapshot_id, m.snapshot_id);
    let m2 = snapshot_of(&lake, 4);
    assert_ne!(m2.snapshot_id, m.snapshot_id);
    assert_eq!(
        latest_snapshot(&lake, "cdc_nndss_weekly")
            .unwrap()
            .unwrap()
            .1
            .snapshot_id,
        m2.snapshot_id
    );
    // A manifest with a key the store doesn't know is refused.
    let mut doc: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("manifest.json")).unwrap()).unwrap();
    doc["surprise"] = json!(1);
    std::fs::write(dir.join("manifest.json"), doc.to_string()).unwrap();
    assert!(hdr_store::Manifest::read(&dir.join("manifest.json")).is_err());
}

#[test]
fn a_full_load_missing_a_declared_field_stops() {
    let lake = scratch("absent");
    let reg = registry();
    let ds = reg.get("cdc_nndss_weekly").unwrap();
    let e = hdr_store::snapshot::refresh_from_ndjson(
        &lake,
        ds,
        "https://data.cdc.gov/x",
        b"{\"states\": \"OHIO\"}\n",
        Utc(0),
    )
    .unwrap_err();
    assert!(e.0.contains("has no"), "{e}");
}

proptest::proptest! {
    #[test]
    fn validate_url_never_panics_and_only_passes_https_to_the_host(s in "\\PC{0,80}") {
        if let Ok(u) = validate_url(&s, HOSTS) {
            proptest::prop_assert_eq!(u.host, "data.cdc.gov");
            proptest::prop_assert!(s.trim().to_lowercase().starts_with("https:"));
        }
    }

    #[test]
    fn private_v4_ranges_are_never_public(a in 0u8..=255, b in 0u8..=255, c in 0u8..=255) {
        for ip in [[10, a, b, c], [127, a, b, c], [192, 168, b, c], [169, 254, b, c], [172, 16 + (a % 16), b, c]] {
            proptest::prop_assert!(!is_public_address(IpAddr::from(ip)));
        }
    }
}
