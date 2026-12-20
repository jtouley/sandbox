//! store.build_snapshot: typed rows from a load's records into datasets/<id>/run_date=<d>/<snapshot>/ with
//! data.parquet and manifest.json, then LATEST. The snapshot id hashes the raw bytes, the contract and semantic
//! versions, `partial` and the method digest, so one id always means the same inputs read the same way.
//! Not ported: the DuckDB file beside the Parquet (this port reads Parquet only), the contract's quality rules
//! (so nothing blocks promotion here) and raw_records/ for dbt.

use std::path::Path;

use hdr_registry::Dataset;
use serde_json::{json, Map, Value};

use crate::lake::{self, Manifest, RawFetch, StoreError};
use crate::staging::{self, Record};

pub fn snapshot_id(fetches: &[RawFetch], ds: &Dataset, partial: bool, digest: &str) -> String {
    let retrieved = fetches
        .iter()
        .map(|f| f.retrieved_at)
        .max()
        .unwrap_or(lake::Utc(0));
    let shas: String = fetches.iter().map(|f| f.sha256.as_str()).collect();
    let py_bool = if partial { "True" } else { "False" };
    let inputs = format!(
        "{shas}|{}|{}|{py_bool}|{digest}",
        ds.contract.version, ds.semantic.version
    );
    format!(
        "{}-{}",
        retrieved.compact(),
        &lake::sha256_hex(inputs.as_bytes())[..12]
    )
}

pub fn build_snapshot(
    lake_dir: &Path,
    ds: &Dataset,
    fetches: &[RawFetch],
    records: &[Record],
    partial: bool,
    method_digest: &str,
) -> Result<Manifest, StoreError> {
    if fetches.is_empty() {
        return Err(StoreError("a snapshot needs at least one fetch".into()));
    }
    lake::write_raw(lake_dir, fetches)?;
    let sid = snapshot_id(fetches, ds, partial, method_digest);
    let out = lake::snapshot_dir(lake_dir, ds.id(), &sid);
    if out.join("manifest.json").is_file() {
        let existing = Manifest::read(&out.join("manifest.json"))?;
        lake::point_latest(lake_dir, ds.id(), &sid)?;
        return Ok(existing);
    }
    if !partial {
        let absent = staging::absent_fields(&ds.contract, records);
        if !absent.is_empty() {
            return Err(StoreError(format!(
                "{}: the publisher's data has no {}; the contract reads them, so the load stops",
                ds.id(),
                absent.join(", ")
            )));
        }
    }
    let rows = records
        .iter()
        .map(|r| staging::stage_record(&ds.contract, r))
        .collect::<Result<Vec<_>, _>>()?;
    let batch = staging::to_batch(&ds.contract, &rows)?;
    let tmp = lake_dir.join(format!(".{}-{}.tmp", ds.id(), std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp)?;
    let res = (|| -> Result<Manifest, StoreError> {
        staging::write_parquet(&tmp.join("data.parquet"), &batch)?;
        let retrieved = fetches
            .iter()
            .map(|f| f.retrieved_at)
            .max()
            .unwrap_or(lake::Utc(0));
        let mut method = Map::new();
        method.insert("type".into(), json!(ds.entry.source.kind()));
        method.insert("digest".into(), json!(method_digest));
        let m = Manifest {
            dataset: ds.id().to_string(),
            snapshot_id: sid.clone(),
            contract_version: ds.contract.version.clone(),
            semantic_version: ds.semantic.version.clone(),
            catalog_status: ds.entry.status.as_str().to_string(),
            retrieved_at: retrieved.isoformat(),
            source_urls: fetches.iter().map(|f| f.url.clone()).collect(),
            raw_sha256: fetches.iter().map(|f| f.sha256.clone()).collect(),
            row_count: rows.len() as u64,
            licence: ds.entry.licence.id.clone(),
            redistribution: ds.entry.licence.redistribution,
            partial,
            origin: "lake".into(),
            release_id: None,
            release_ref: None,
            run_date: None,
            release_contract_version: None,
            release_files: Default::default(),
            notes: vec![],
            quality: Map::new(),
            silver: [("row_count".to_string(), Value::from(rows.len() as u64))]
                .into_iter()
                .collect(),
            layouts: Default::default(),
            files: [(
                "data.parquet".to_string(),
                lake::sha256_file(&tmp.join("data.parquet"))?,
            )]
            .into_iter()
            .collect(),
            method,
            contract_sha256: Some(ds.contract_sha256.clone()),
            build_id: None,
            build_manifest_sha256: None,
        };
        let text = serde_json::to_string_pretty(&m).map_err(|e| StoreError(e.to_string()))? + "\n";
        std::fs::write(tmp.join("manifest.json"), text)?;
        if let Some(p) = out.parent() {
            std::fs::create_dir_all(p)?;
        }
        std::fs::rename(&tmp, &out)?;
        Ok(m)
    })();
    let _ = std::fs::remove_dir_all(&tmp);
    let m = res?;
    lake::point_latest(lake_dir, ds.id(), &sid)?;
    Ok(m)
}

/// A load from records on disk (newline-delimited JSON), for `refresh-from-fixture`: the file's bytes are the
/// raw object, cited under `url`, and the records are staged as a fetch's would be.
pub fn refresh_from_ndjson(
    lake_dir: &Path,
    ds: &Dataset,
    url: &str,
    ndjson: &[u8],
    retrieved_at: lake::Utc,
) -> Result<Manifest, StoreError> {
    let text = std::str::from_utf8(ndjson).map_err(|e| StoreError(e.to_string()))?;
    let mut records = Vec::new();
    for (i, line) in text
        .lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty())
    {
        match serde_json::from_str::<Value>(line) {
            Ok(Value::Object(m)) => records.push(m),
            _ => return Err(StoreError(format!("line {} is not a JSON object", i + 1))),
        }
    }
    let fetch = RawFetch::new(url, ndjson.to_vec(), retrieved_at);
    build_snapshot(lake_dir, ds, &[fetch], &records, false, "fixture")
}
