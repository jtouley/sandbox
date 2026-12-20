//! store.py's local lake: raw/<sha256> (re-hashed whenever reused), datasets/<id>/run_date=<d>/<snapshot>/ with
//! manifest.json and data.parquet, LATEST swapped in one step, and the append-only fetch log
//! fetch_log/source=<id>/run_date=<YYYY-MM-DD>.jsonl. A local directory only: nothing here publishes anywhere.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub fn sha256_hex(bytes: &[u8]) -> String {
    hdr_registry::hex(&Sha256::digest(bytes))
}

pub fn sha256_file(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut f = fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hdr_registry::hex(&h.finalize()))
}

fn is_sha256(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// `\d{8}T\d{6}Z-[0-9a-f]{12}`.
pub fn is_snapshot_id(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 29
        && b[..8].iter().all(u8::is_ascii_digit)
        && b[8] == b'T'
        && b[9..15].iter().all(u8::is_ascii_digit)
        && b[15] == b'Z'
        && b[16] == b'-'
        && b[17..]
            .iter()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
}

/// A UTC instant, microseconds since the epoch, formatted as Python's datetime.isoformat() does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Utc(pub i64);

impl Utc {
    pub fn now() -> Utc {
        let d = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Utc(d.as_micros() as i64)
    }
    fn parts(self) -> (i64, u32, u32, i64, i64, i64, i64) {
        let secs = self.0.div_euclid(1_000_000);
        let micros = self.0.rem_euclid(1_000_000);
        let days = secs.div_euclid(86_400);
        let sod = secs.rem_euclid(86_400);
        let (y, m, d) = civil_from_days(days);
        (y, m, d, sod / 3600, (sod / 60) % 60, sod % 60, micros)
    }
    /// 2026-12-20T10:00:00.123456+00:00 (the fraction left out when zero, as Python does).
    pub fn isoformat(self) -> String {
        let (y, m, d, hh, mm, ss, us) = self.parts();
        if us == 0 {
            format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}+00:00")
        } else {
            format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{us:06}+00:00")
        }
    }
    /// 20261220T100000Z, the snapshot id's prefix.
    pub fn compact(self) -> String {
        let (y, m, d, hh, mm, ss, _) = self.parts();
        format!("{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}Z")
    }
    pub fn date(self) -> String {
        let (y, m, d, ..) = self.parts();
        format!("{y:04}-{m:02}-{d:02}")
    }
}

/// Howard Hinnant's civil_from_days.
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// One publisher response, as fetched.
#[derive(Debug, Clone)]
pub struct RawFetch {
    pub url: String,
    pub content: Vec<u8>,
    pub sha256: String,
    pub retrieved_at: Utc,
}

impl RawFetch {
    pub fn new(url: impl Into<String>, content: Vec<u8>, retrieved_at: Utc) -> RawFetch {
        let sha256 = sha256_hex(&content);
        RawFetch {
            url: url.into(),
            content,
            sha256,
            retrieved_at,
        }
    }
}

#[derive(Debug)]
pub struct StoreError(pub String);
impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for StoreError {}
impl From<std::io::Error> for StoreError {
    fn from(e: std::io::Error) -> Self {
        StoreError(e.to_string())
    }
}

/// manifest.json, field for field as store.Manifest writes it (unknown keys refused when read).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub dataset: String,
    pub snapshot_id: String,
    pub contract_version: String,
    pub semantic_version: String,
    pub catalog_status: String,
    pub retrieved_at: String,
    pub source_urls: Vec<String>,
    pub raw_sha256: Vec<String>,
    pub row_count: u64,
    pub licence: String,
    pub redistribution: bool,
    pub partial: bool,
    #[serde(default = "lake_origin")]
    pub origin: String,
    #[serde(default)]
    pub release_id: Option<String>,
    #[serde(default)]
    pub release_ref: Option<String>,
    #[serde(default)]
    pub run_date: Option<String>,
    #[serde(default)]
    pub release_contract_version: Option<String>,
    #[serde(default)]
    pub release_files: BTreeMap<String, String>,
    #[serde(default)]
    pub notes: Vec<String>,
    #[serde(default)]
    pub quality: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub silver: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub layouts: BTreeMap<String, String>,
    #[serde(default)]
    pub files: BTreeMap<String, String>,
    #[serde(default)]
    pub method: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub contract_sha256: Option<String>,
    /// Read-path fields the Python never stores (READ_PATH_ONLY); accepted when present.
    #[serde(default, skip_serializing)]
    pub build_id: Option<String>,
    #[serde(default, skip_serializing)]
    pub build_manifest_sha256: Option<String>,
}

fn lake_origin() -> String {
    "lake".into()
}

impl Manifest {
    pub fn read(path: &Path) -> Result<Manifest, StoreError> {
        let text = fs::read_to_string(path)?;
        serde_json::from_str(&text).map_err(|e| {
            StoreError(format!(
                "{} is not a snapshot manifest ({e})",
                path.display()
            ))
        })
    }
}

pub fn run_date_of(snapshot_id: &str) -> String {
    format!(
        "{}-{}-{}",
        &snapshot_id[0..4],
        &snapshot_id[4..6],
        &snapshot_id[6..8]
    )
}

pub fn snapshot_dir(lake: &Path, dataset_id: &str, snapshot_id: &str) -> PathBuf {
    let base = lake.join("datasets").join(dataset_id);
    let new = base
        .join(format!("run_date={}", run_date_of(snapshot_id)))
        .join(snapshot_id);
    let old = base.join(snapshot_id);
    if old.is_dir() && !new.is_dir() {
        old
    } else {
        new
    }
}

/// store.raw_problem: why raw/<sha256> can't be trusted, or None when its bytes hash to its name.
pub fn raw_problem(lake: &Path, sha256: &str) -> Option<String> {
    if !is_sha256(sha256) {
        return Some(format!(
            "the snapshot cites {:?} as a raw file, which is not a sha256",
            sha256.chars().take(80).collect::<String>()
        ));
    }
    let path = lake.join("raw").join(sha256);
    if path.is_symlink() {
        return Some(format!(
            "the raw file raw/{sha256} is a link to another file, not the stored bytes"
        ));
    }
    if !path.is_file() {
        return Some(format!(
            "the raw file raw/{sha256} is missing from the lake"
        ));
    }
    match sha256_file(&path) {
        Err(e) => Some(format!("the raw file raw/{sha256} can't be read ({e})")),
        Ok(got) if got != sha256 => Some(format!(
            "the raw file raw/{sha256} no longer holds the bytes it is named for (they hash to {}...)",
            &got[..12]
        )),
        Ok(_) => None,
    }
}

/// store.write_raw: keep each fetch's bytes at raw/<sha256>; a stored object is re-hashed whenever reused.
pub fn write_raw(lake: &Path, fetches: &[RawFetch]) -> Result<(), StoreError> {
    let raw = lake.join("raw");
    fs::create_dir_all(&raw)?;
    for f in fetches {
        if !is_sha256(&f.sha256) {
            return Err(StoreError(format!(
                "the fetch of {} carries a value that is not a sha256",
                f.url
            )));
        }
        if !f.content.is_empty() && sha256_hex(&f.content) != f.sha256 {
            return Err(StoreError(format!("sha256 mismatch for {}", f.url)));
        }
        let target = raw.join(&f.sha256);
        if target.exists() || target.is_symlink() {
            if let Some(why) = raw_problem(lake, &f.sha256) {
                return Err(StoreError(why));
            }
            continue;
        }
        atomic_write(&target, &f.content)?;
    }
    Ok(())
}

/// Write a temporary file beside `target`, then rename it into place: a crash never leaves half a file.
pub fn atomic_write(target: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let name = target
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let tmp = target.with_file_name(format!(".{name}.{}.tmp", std::process::id()));
    let res = (|| {
        fs::write(&tmp, bytes)?;
        fs::rename(&tmp, target)
    })();
    let _ = fs::remove_file(&tmp);
    res.map_err(StoreError::from)
}

/// store._point_latest.
pub fn point_latest(lake: &Path, dataset_id: &str, snapshot_id: &str) -> Result<(), StoreError> {
    let dir = lake.join("datasets").join(dataset_id);
    fs::create_dir_all(&dir)?;
    atomic_write(&dir.join("LATEST"), format!("{snapshot_id}\n").as_bytes())
}

/// store.latest_snapshot: the snapshot LATEST names and its manifest, or None.
pub fn latest_snapshot(
    lake: &Path,
    dataset_id: &str,
) -> Result<Option<(PathBuf, Manifest)>, StoreError> {
    let pointer = lake.join("datasets").join(dataset_id).join("LATEST");
    if !pointer.is_file() {
        return Ok(None);
    }
    let sid = fs::read_to_string(&pointer)?.trim().to_string();
    if !is_snapshot_id(&sid) {
        return Err(StoreError(format!(
            "{}: not a snapshot id",
            pointer.display()
        )));
    }
    let path = snapshot_dir(lake, dataset_id, &sid);
    let m = Manifest::read(&path.join("manifest.json"))?;
    Ok(Some((path, m)))
}

/// store.FetchLog: one JSON row per fetch attempt.
pub struct FetchLog {
    pub lake: PathBuf,
    pub source: String,
}

#[derive(Debug, Default, Clone)]
pub struct Attempt<'a> {
    pub ok: bool,
    pub http_status: Option<u16>,
    pub size: Option<u64>,
    pub sha256: Option<&'a str>,
    pub error: Option<&'a str>,
    pub note: Option<&'a str>,
    pub code: Option<&'a str>,
}

impl FetchLog {
    pub fn new(lake: &Path, source: &str) -> FetchLog {
        FetchLog {
            lake: lake.to_path_buf(),
            source: source.to_string(),
        }
    }
    pub fn path(&self, when: Utc) -> PathBuf {
        self.lake
            .join("fetch_log")
            .join(format!("source={}", self.source))
            .join(format!("run_date={}.jsonl", when.date()))
    }
    pub fn record(
        &self,
        url: &str,
        when: Utc,
        a: &Attempt<'_>,
    ) -> Result<serde_json::Value, StoreError> {
        use serde_json::{json, Value};
        let mut row = serde_json::Map::new();
        row.insert("source".into(), json!(self.source));
        row.insert("url".into(), json!(url));
        row.insert("attempted_at".into(), json!(when.isoformat()));
        row.insert("status".into(), json!(if a.ok { "ok" } else { "error" }));
        row.insert("http_status".into(), json!(a.http_status));
        row.insert("bytes".into(), json!(a.size));
        row.insert("sha256".into(), json!(a.sha256));
        let error = if a.ok {
            Value::Null
        } else {
            json!(a.error.unwrap_or("the fetch failed for an unknown reason"))
        };
        row.insert("error".into(), error);
        if let (Some(c), false) = (a.code, a.ok) {
            row.insert("code".into(), json!(c));
        }
        if let Some(n) = a.note {
            row.insert("note".into(), json!(n));
        }
        let target = self.path(when);
        if let Some(p) = target.parent() {
            fs::create_dir_all(p)?;
        }
        let mut fh = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&target)?;
        let line = py_json(&Value::Object(row.clone()));
        writeln!(fh, "{line}")?;
        Ok(Value::Object(row))
    }
}

/// json.dumps with Python's default separators (", " and ": ") and ASCII escaping, keys in insertion order.
pub fn py_json(v: &serde_json::Value) -> String {
    use serde_json::Value;
    match v {
        Value::Object(m) => {
            let parts: Vec<String> = m
                .iter()
                .map(|(k, v)| format!("{}: {}", py_str_lit(k), py_json(v)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
        Value::Array(a) => format!("[{}]", a.iter().map(py_json).collect::<Vec<_>>().join(", ")),
        Value::String(s) => py_str_lit(s),
        other => other.to_string(),
    }
}

fn py_str_lit(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                let mut buf = [0u16; 2];
                for u in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{u:04x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// sort_keys=True: the same value with every object's keys sorted, for digests that must match the Python's.
pub fn sorted_keys(v: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match v {
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let mut out = serde_json::Map::new();
            for k in keys {
                out.insert(k.clone(), sorted_keys(&m[k]));
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(sorted_keys).collect()),
        other => other.clone(),
    }
}

/// store.write_ndjson: every value as text (None stays null), one record a line.
pub fn write_ndjson(
    path: &Path,
    records: &[serde_json::Map<String, serde_json::Value>],
) -> Result<(), StoreError> {
    use serde_json::Value;
    let mut out = String::new();
    for r in records {
        let row: serde_json::Map<String, Value> = r
            .iter()
            .map(|(k, v)| {
                let text = match v {
                    Value::Null => Value::Null,
                    Value::String(s) => Value::String(s.clone()),
                    Value::Bool(b) => Value::String(if *b { "True" } else { "False" }.into()),
                    other => Value::String(other.to_string()),
                };
                (k.clone(), text)
            })
            .collect();
        out.push_str(&py_json(&Value::Object(row)));
        out.push('\n');
    }
    fs::write(path, out)?;
    Ok(())
}
