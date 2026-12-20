use std::path::{Path, PathBuf};

use hdr_registry::{load_dataset, load_registry, validate_each};

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// A copy of the fixtures in a scratch dir, with one file's text changed by `edit`.
fn mutated(file: &str, edit: impl Fn(&str) -> String) -> PathBuf {
    let n = std::sync::atomic::AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "hdr-registry-{}-{}-{}",
        std::process::id(),
        file.replace('/', "_"),
        n.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    for sub in ["catalog", "contracts", "semantic"] {
        std::fs::create_dir_all(dir.join(sub)).unwrap();
        for e in std::fs::read_dir(fixtures().join(sub)).unwrap() {
            let p = e.unwrap().path();
            std::fs::copy(&p, dir.join(sub).join(p.file_name().unwrap())).unwrap();
        }
    }
    let target = dir.join(file);
    let text = std::fs::read_to_string(&target).unwrap();
    let new = edit(&text);
    assert_ne!(new, text, "the edit changed nothing in {file}");
    std::fs::write(&target, new).unwrap();
    dir
}

fn load_err(root: &Path, id: &str) -> String {
    load_dataset(root, &root.join(format!("catalog/{id}.yaml")))
        .unwrap_err()
        .0
}

#[test]
fn fixtures_load_and_cross_check() {
    let reg = load_registry(&fixtures()).expect("the copied fixtures load");
    assert_eq!(reg.datasets.len(), 4);
    let nndss = reg.get("cdc_nndss_weekly").unwrap();
    assert!(nndss
        .contract
        .total_rows
        .as_deref()
        .unwrap()
        .contains("location2 IS NOT NULL"));
    assert_eq!(nndss.contract_sha256.len(), 64);
    assert_eq!(
        reg.get("census_county_pop")
            .unwrap()
            .contract
            .total_rows
            .as_deref(),
        Some("sumlev = '040'")
    );
    assert_eq!(nndss.entry.tier(), "public");
}

#[test]
fn unknown_catalog_key_is_refused() {
    let root = mutated("catalog/cdc_nndss_weekly.yaml", |t| {
        t.replacen("title:", "titel: x\ntitle:", 1)
    });
    assert!(load_err(&root, "cdc_nndss_weekly").contains("unknown field `titel`"));
}

#[test]
fn unknown_semantic_key_is_refused() {
    let root = mutated("semantic/cdc_nndss_weekly.yaml", |t| {
        t.replacen("dataset:", "datasett: x\ndataset:", 1)
    });
    assert!(load_err(&root, "cdc_nndss_weekly").contains("unknown field `datasett`"));
}

#[test]
fn http_url_is_refused() {
    let root = mutated("catalog/cdc_nndss_weekly.yaml", |t| {
        t.replacen("api_url: https://", "api_url: http://", 1)
    });
    assert!(load_err(&root, "cdc_nndss_weekly").contains("publisher URLs must be https"));
}

#[test]
fn unreviewed_licence_cannot_be_redistributed() {
    let root = mutated("catalog/cdc_nndss_weekly.yaml", |t| {
        t.replacen("public-domain-us-federal", "cc-by-nc", 1)
    });
    assert!(load_err(&root, "cdc_nndss_weekly").contains("not on the reviewed list"));
}

#[test]
fn total_rows_with_a_subquery_is_refused() {
    let root = mutated("contracts/census_county_pop.odcs.yaml", |t| {
        t.replacen("sumlev = '040'", "sumlev IN (SELECT 1)", 1)
    });
    let e = load_err(&root, "census_county_pop");
    assert!(e.contains("totalRows") && e.contains("Subquery"), "{e}");
}

#[test]
fn total_rows_with_an_unknown_column_is_refused() {
    let root = mutated("contracts/census_county_pop.odcs.yaml", |t| {
        t.replacen("sumlev = '040'", "sumlevel = '040'", 1)
    });
    assert!(load_err(&root, "census_county_pop").contains("unknown column"));
}

#[test]
fn wrong_logical_type_is_refused() {
    let root = mutated("contracts/cdc_nndss_weekly.odcs.yaml", |t| {
        t.replacen("logicalType: string", "logicalType: integer", 1)
    });
    assert!(load_err(&root, "cdc_nndss_weekly").contains("does not match physicalType"));
}

#[test]
fn semantic_dataset_must_match() {
    let root = mutated("semantic/cdc_nndss_weekly.yaml", |t| {
        t.replacen("dataset: cdc_nndss_weekly", "dataset: other", 1)
    });
    assert!(load_err(&root, "cdc_nndss_weekly").contains("semantic model names dataset"));
}

/// With HDR_ORIGINAL set to a checkout of the original repo, every catalog file loads and the registry-wide
/// checks pass, as the Python's `validate` reports for the same checkout (72 entries, exit 0 at the time of the
/// port). bench/registry_parity.sh compares the two verdict by verdict, mutations included.
#[test]
fn every_original_file_loads() {
    let Some(root) = std::env::var_os("HDR_ORIGINAL").map(PathBuf::from) else {
        eprintln!("HDR_ORIGINAL not set; skipping the full-catalog check");
        return;
    };
    let fails: Vec<_> = validate_each(&root)
        .into_iter()
        .filter(|(_, r)| r.is_err())
        .collect();
    assert!(fails.is_empty(), "{fails:#?}");
    let reg = load_registry(&root).expect("registry-wide checks pass");
    assert!(reg.datasets.len() >= 72);
}
