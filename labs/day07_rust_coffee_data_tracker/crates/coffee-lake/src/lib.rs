//! An append-only local Parquet lake (lake.py), with the original's layout:
//! `{table}/run_date=YYYY-MM-DD/batch={batch_id}.parquet`, and `enrichments/method={method}/...` for enrichments.
//!
//! Append-only is enforced three ways: a file is published by `hard_link`, which fails if the name exists (the
//! original checks `exists()` and then renames, which replaces a file created in between); published files are made
//! read-only; and nothing in this crate opens a published file for writing. The lake is a local directory only: a
//! URL (`hf://`, `s3://`, ...) is refused, so this code can't reach the remote lake.

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use chrono::{DateTime, NaiveDate, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum LakeError {
    #[error("lake files are immutable: {0} exists")]
    Exists(PathBuf),
    #[error("not a local lake: {0} (this lake is a local directory; the remote lake is never written)")]
    NotLocal(String),
    #[error("not a batch id: {0:?}")]
    BadBatch(String),
    #[error("path escapes the lake: {0}")]
    Escapes(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// The tables this lake holds. A row type names its table ([`Row::TABLE`]), so rows can't land in another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Table {
    Snapshots,
    Fetches,
    Bodies,
    Enrichments,
}

impl Table {
    pub const ALL: [Table; 4] = [Table::Snapshots, Table::Fetches, Table::Bodies, Table::Enrichments];

    pub fn as_str(self) -> &'static str {
        match self {
            Table::Snapshots => "snapshots",
            Table::Fetches => "fetches",
            Table::Bodies => "bodies",
            Table::Enrichments => "enrichments",
        }
    }
}

/// UTC timestamps (whole seconds, as the original stores them), written as Parquet TIMESTAMP(MILLIS, UTC).
/// pyarrow reads the original's columns back as `timestamp[s, tz=UTC]` from the Arrow schema it embeds; these read
/// back as `timestamp[ms, tz=+00:00]`: the same instants, a different unit and zone spelling (a named zone needs the
/// chrono-tz database, a large dependency for one zone).
fn ts() -> DataType {
    DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into()))
}

fn s(name: &str) -> Field {
    Field::new(name, DataType::Utf8, true)
}

fn list(name: &str, item: DataType) -> Field {
    Field::new(name, DataType::List(Arc::new(Field::new("item", item, true))), true)
}

/// lake.py's VARIANT struct.
fn variant() -> DataType {
    DataType::Struct(Fields::from(vec![
        s("variant_id"),
        s("title"),
        Field::new("price_usd", DataType::Float64, true),
        Field::new("grams", DataType::Int32, true),
        Field::new("available", DataType::Boolean, true),
        s("currency"),
    ]))
}

/// The Arrow schema of each table, column for column as lake.py's SCHEMAS (fetches: its scalar columns; the
/// nested per-request diagnostics are not ported).
pub fn schema(table: Table) -> Schema {
    let f = |n: &str, t: DataType| Field::new(n, t, true);
    Schema::new(match table {
        Table::Snapshots => vec![
            f("run_date", DataType::Date32),
            s("batch_id"),
            f("fetched_at", ts()),
            s("roaster_id"),
            s("product_id"),
            s("handle"),
            s("url"),
            s("title"),
            s("platform"),
            s("vendor"),
            s("product_type"),
            list("tags", DataType::Utf8),
            s("image"),
            s("body_hash"),
            list("variants", variant()),
            f("is_coffee", DataType::Boolean),
            f("published_at", ts()),
            s("payload_hash"),
        ],
        Table::Fetches => vec![
            f("run_date", DataType::Date32),
            s("batch_id"),
            f("fetched_at", ts()),
            s("roaster_id"),
            s("adapter"),
            s("status"),
            s("error"),
            f("products", DataType::Int32),
            f("coffees", DataType::Int32),
            f("pages", DataType::Int32),
            f("requests", DataType::Int32),
            f("duration_s", DataType::Float64),
            s("code_version"),
            f("partial", DataType::Boolean),
        ],
        Table::Bodies => vec![s("body_hash"), s("body_text"), f("first_seen_run", DataType::Date32)],
        Table::Enrichments => vec![
            f("extracted_at", ts()),
            s("roaster_id"),
            s("product_id"),
            s("body_hash"),
            s("method"),
            f("needs_llm", DataType::Boolean),
            s("origin_country"),
            s("origin_region"),
            s("producer"),
            s("process"),
            list("varietals", DataType::Utf8),
            f("elevation_masl_min", DataType::Int32),
            f("elevation_masl_max", DataType::Int32),
            s("roast_level"),
            list("tasting_notes", DataType::Utf8),
            f("is_blend", DataType::Boolean),
            f("is_decaf", DataType::Boolean),
        ],
    })
}

/// A row of one table.
pub trait Row: Serialize + DeserializeOwned {
    const TABLE: Table;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VariantRow {
    pub variant_id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub price_usd: Option<f64>,
    #[serde(default)]
    pub grams: Option<i32>,
    #[serde(default)]
    pub available: Option<bool>,
    #[serde(default)]
    pub currency: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnapshotRow {
    pub run_date: NaiveDate,
    pub batch_id: String,
    pub fetched_at: DateTime<Utc>,
    pub roaster_id: String,
    pub product_id: String,
    pub handle: String,
    pub url: String,
    pub title: String,
    pub platform: String,
    #[serde(default)]
    pub vendor: Option<String>,
    #[serde(default)]
    pub product_type: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub body_hash: Option<String>,
    #[serde(default)]
    pub variants: Vec<VariantRow>,
    #[serde(default)]
    pub is_coffee: Option<bool>,
    #[serde(default)]
    pub published_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub payload_hash: Option<String>,
}

impl Row for SnapshotRow {
    const TABLE: Table = Table::Snapshots;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FetchRow {
    pub run_date: NaiveDate,
    pub batch_id: String,
    pub fetched_at: DateTime<Utc>,
    pub roaster_id: String,
    pub adapter: String,
    pub status: String,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub products: Option<i32>,
    #[serde(default)]
    pub coffees: Option<i32>,
    #[serde(default)]
    pub pages: Option<i32>,
    #[serde(default)]
    pub requests: Option<i32>,
    #[serde(default)]
    pub duration_s: Option<f64>,
    #[serde(default)]
    pub code_version: Option<String>,
    #[serde(default)]
    pub partial: Option<bool>,
}

impl Row for FetchRow {
    const TABLE: Table = Table::Fetches;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BodyRow {
    pub body_hash: String,
    pub body_text: String,
    pub first_seen_run: NaiveDate,
}

impl Row for BodyRow {
    const TABLE: Table = Table::Bodies;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnrichmentRow {
    pub extracted_at: DateTime<Utc>,
    pub roaster_id: String,
    pub product_id: String,
    pub body_hash: String,
    pub method: String,
    pub needs_llm: Option<bool>,
    #[serde(default)]
    pub origin_country: Option<String>,
    #[serde(default)]
    pub origin_region: Option<String>,
    #[serde(default)]
    pub producer: Option<String>,
    #[serde(default)]
    pub process: Option<String>,
    #[serde(default)]
    pub varietals: Vec<String>,
    #[serde(default)]
    pub elevation_masl_min: Option<i32>,
    #[serde(default)]
    pub elevation_masl_max: Option<i32>,
    #[serde(default)]
    pub roast_level: Option<String>,
    #[serde(default)]
    pub tasting_notes: Vec<String>,
    #[serde(default)]
    pub is_blend: Option<bool>,
    #[serde(default)]
    pub is_decaf: Option<bool>,
}

impl Row for EnrichmentRow {
    const TABLE: Table = Table::Enrichments;
}

/// A batch id: `%Y%m%dT%H%M%S-` and six lowercase hex digits, sortable and unique per step.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BatchId(String);

impl BatchId {
    pub fn new(now: DateTime<Utc>) -> Self {
        use std::hash::{BuildHasher, Hasher};
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(now.timestamp_nanos_opt().unwrap_or_default() as u128);
        h.write_u32(std::process::id());
        BatchId(format!("{}-{:06x}", now.format("%Y%m%dT%H%M%S"), h.finish() & 0xff_ffff))
    }

    pub fn parse(s: &str) -> Result<Self, LakeError> {
        let b = s.as_bytes();
        let ok = b.len() == 22
            && b[..8].iter().all(u8::is_ascii_digit)
            && b[8] == b'T'
            && b[9..15].iter().all(u8::is_ascii_digit)
            && b[15] == b'-'
            && b[16..].iter().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c));
        ok.then(|| BatchId(s.to_string())).ok_or_else(|| LakeError::BadBatch(s.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One Parquet file of the lake, as `ls` lists it.
#[derive(Debug, Clone, Serialize)]
pub struct FileInfo {
    pub path: String,
    pub table: String,
    pub rows: i64,
    pub bytes: u64,
}

pub struct Lake {
    root: PathBuf,
}

impl Lake {
    /// A lake in a local directory (created if missing). Anything that looks like a URL is refused.
    pub fn local(root: impl AsRef<Path>) -> Result<Self, LakeError> {
        let shown = root.as_ref().to_string_lossy().to_string();
        if shown.contains("://") || shown.starts_with("hf:") {
            return Err(LakeError::NotLocal(shown));
        }
        fs::create_dir_all(root.as_ref())?;
        Ok(Lake { root: root.as_ref().to_path_buf() })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn checked(&self, rel: &str) -> Result<PathBuf, LakeError> {
        let p = Path::new(rel);
        if p.is_absolute() || p.components().any(|c| !matches!(c, Component::Normal(_))) {
            return Err(LakeError::Escapes(rel.to_string()));
        }
        Ok(self.root.join(p))
    }

    /// Write rows as a new Parquet file at `rel`; refuses to replace any file. None when there are no rows.
    pub fn write<R: Row>(&self, rel: &str, rows: &[R]) -> Result<Option<PathBuf>, LakeError> {
        if rows.is_empty() {
            return Ok(None);
        }
        let path = self.checked(rel)?;
        if path.exists() {
            return Err(LakeError::Exists(path));
        }
        let schema = Arc::new(schema(R::TABLE));
        let mut decoder = arrow_json::ReaderBuilder::new(schema.clone()).build_decoder()?;
        decoder.serialize(rows)?;
        let batch = decoder.flush()?.unwrap_or_else(|| RecordBatch::new_empty(schema.clone()));
        let parent = path.parent().expect("a file in a folder");
        fs::create_dir_all(parent)?;
        let tmp =
            parent.join(format!(".{}.tmp-{}", path.file_name().expect("a name").to_string_lossy(), std::process::id()));
        {
            let file = fs::File::create_new(&tmp)?;
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_coerce_types(true)
                .build();
            let mut w = ArrowWriter::try_new(file, schema, Some(props))?;
            w.write(&batch)?;
            w.close()?;
        }
        let published = fs::hard_link(&tmp, &path);
        fs::remove_file(&tmp)?;
        match published {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Err(LakeError::Exists(path)),
            Err(e) => return Err(e.into()),
        }
        let mut perms = fs::metadata(&path)?.permissions();
        perms.set_readonly(true);
        fs::set_permissions(&path, perms)?;
        Ok(Some(path))
    }

    /// The partition path lake.py uses: `{table}/run_date=.../batch=....parquet` (enrichments under their method).
    pub fn partition_path(table: Table, run_date: NaiveDate, batch: &BatchId, method: Option<&str>) -> String {
        let prefix = match (table, method) {
            (Table::Enrichments, Some(m)) => format!("enrichments/method={m}"),
            _ => table.as_str().to_string(),
        };
        format!("{prefix}/run_date={run_date}/batch={}.parquet", batch.as_str())
    }

    pub fn write_partition<R: Row>(
        &self,
        run_date: NaiveDate,
        batch: &BatchId,
        method: Option<&str>,
        rows: &[R],
    ) -> Result<Option<PathBuf>, LakeError> {
        if let Some(m) = method {
            if m.is_empty() || !m.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err(LakeError::Escapes(m.to_string()));
            }
        }
        self.write(&Self::partition_path(R::TABLE, run_date, batch, method), rows)
    }

    fn parquet_files(&self, table: Table) -> Result<Vec<PathBuf>, LakeError> {
        let mut out = vec![];
        let mut stack = vec![self.root.join(table.as_str())];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = fs::read_dir(&dir) else { continue };
            for e in entries {
                let p = e?.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.extension().is_some_and(|x| x == "parquet") {
                    out.push(p);
                }
            }
        }
        out.sort();
        Ok(out)
    }

    /// Every file of every table, with its row count from the Parquet footer.
    pub fn ls(&self) -> Result<Vec<FileInfo>, LakeError> {
        let mut out = vec![];
        for t in Table::ALL {
            for p in self.parquet_files(t)? {
                let file = fs::File::open(&p)?;
                let bytes = file.metadata()?.len();
                let meta = ParquetRecordBatchReaderBuilder::try_new(file)?.metadata().clone();
                let rel = p.strip_prefix(&self.root).unwrap_or(&p).to_string_lossy().to_string();
                out.push(FileInfo {
                    path: rel,
                    table: t.as_str().into(),
                    rows: meta.file_metadata().num_rows(),
                    bytes,
                });
            }
        }
        Ok(out)
    }

    /// Every row of a table, in file order.
    pub fn read<R: Row>(&self) -> Result<Vec<R>, LakeError> {
        let mut out = vec![];
        for p in self.parquet_files(R::TABLE)? {
            let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&p)?)?.build()?;
            for batch in reader {
                let batch = batch?;
                let mut w = arrow_json::ArrayWriter::new(Vec::new());
                w.write(&batch)?;
                w.finish()?;
                let buf = w.into_inner();
                if !buf.is_empty() {
                    out.extend(serde_json::from_slice::<Vec<R>>(&buf)?);
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("coffee-lake-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn snap(pid: &str) -> SnapshotRow {
        SnapshotRow {
            run_date: NaiveDate::from_ymd_opt(2026, 12, 20).unwrap(),
            batch_id: "20261220T120000-abcdef".into(),
            fetched_at: "2026-12-20T12:00:00Z".parse().unwrap(),
            roaster_id: "r.com".into(),
            product_id: pid.into(),
            handle: "h".into(),
            url: "https://r.com/products/h".into(),
            title: "Kenya".into(),
            platform: "shopify".into(),
            vendor: Some("R".into()),
            product_type: None,
            tags: vec!["light".into()],
            image: None,
            body_hash: Some("0123456789abcdef".into()),
            variants: vec![VariantRow {
                variant_id: "1".into(),
                title: Some("12 oz".into()),
                price_usd: Some(18.5),
                grams: Some(340),
                available: Some(true),
                currency: Some("USD".into()),
            }],
            is_coffee: Some(true),
            published_at: None,
            payload_hash: Some("p".into()),
        }
    }

    #[test]
    fn round_trips_and_refuses_overwrites() {
        let root = tmpdir("rt");
        let lake = Lake::local(&root).unwrap();
        let batch = BatchId::parse("20261220T120000-abcdef").unwrap();
        let date = NaiveDate::from_ymd_opt(2026, 12, 20).unwrap();
        let rows = vec![snap("1"), snap("2")];
        let p = lake.write_partition(date, &batch, None, &rows).unwrap().unwrap();
        assert!(p.ends_with("snapshots/run_date=2026-12-20/batch=20261220T120000-abcdef.parquet"));
        assert!(fs::metadata(&p).unwrap().permissions().readonly());
        assert!(matches!(lake.write_partition(date, &batch, None, &rows), Err(LakeError::Exists(_))));
        assert_eq!(lake.read::<SnapshotRow>().unwrap(), rows);
        let ls = lake.ls().unwrap();
        assert_eq!((ls.len(), ls[0].rows), (1, 2));
        fs::remove_dir_all(&root).unwrap(); // a read-only file still goes with its (writable) folder
    }

    #[test]
    fn refuses_remote_and_escaping_paths() {
        assert!(matches!(Lake::local("hf://datasets/x/y"), Err(LakeError::NotLocal(_))));
        let root = tmpdir("esc");
        let lake = Lake::local(&root).unwrap();
        assert!(matches!(lake.write("../x.parquet", &[snap("1")]), Err(LakeError::Escapes(_))));
        assert!(matches!(lake.write("/tmp/x.parquet", &[snap("1")]), Err(LakeError::Escapes(_))));
        assert!(BatchId::parse("../../etc").is_err());
        assert!(BatchId::parse(BatchId::new(Utc::now()).as_str()).is_ok());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn enrichments_sit_under_their_method() {
        let b = BatchId::parse("20261220T120000-000001").unwrap();
        let d = NaiveDate::from_ymd_opt(2026, 1, 2).unwrap();
        assert_eq!(
            Lake::partition_path(Table::Enrichments, d, &b, Some("rules")),
            "enrichments/method=rules/run_date=2026-01-02/batch=20261220T120000-000001.parquet"
        );
    }
}
