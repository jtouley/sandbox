//! The read path (query.py and tools.py, the parts get_series, get_rate, describe_dataset, list_sources,
//! get_provenance and query_sql need), over Parquet snapshots in a local lake, without DuckDB.
//!
//! Every answer carries its provenance (source URL, retrieved_at, the raw bytes' sha256, the dataset version:
//! hard rule 8). A publisher's flag is returned with its meaning and never turned into a number: an empty count
//! stays empty (hard rule 2), and no rate is worked out from it. Refusals are plain words with a next step.

pub mod eval;
pub mod sql;
pub mod tools;

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use hdr_registry::semantic::{Aggregation, FilterValue, SeriesMeasure};
use hdr_registry::{Dataset, Registry};
use hdr_sqlguard::predicate::label_key;
use hdr_store::staging::Cell;
use hdr_store::Manifest;
use serde::Serialize;
use sqlparser::ast::Expr;

use eval::{eval, Row, V};

/// A refusal in plain clinical words, with a next step (hard rule 12). `code` is for programs.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Refusal {
    pub code: String,
    pub message: String,
}

impl Refusal {
    pub fn new(code: &str, message: impl Into<String>) -> Refusal {
        Refusal {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub type Answer<T> = Result<T, Refusal>;

/// Where a number came from (ADR 0003, hard rule 8).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Provenance {
    pub source_id: String,
    pub title: String,
    pub publisher: String,
    pub source_urls: Vec<String>,
    pub landing_url: String,
    pub retrieved_at: String,
    pub raw_sha256: Vec<String>,
    pub snapshot_id: String,
    pub row_count: u64,
    pub contract_version: String,
    pub semantic_version: String,
    pub licence: String,
    pub citation: String,
    pub partial: bool,
}

/// One loaded snapshot: the contract's columns, typed rows and the manifest they came with.
pub struct Table {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Cell>>,
    pub manifest: Manifest,
    index: HashMap<String, usize>,
}

impl Table {
    pub fn col(&self, name: &str) -> Option<usize> {
        self.index.get(&name.to_lowercase()).copied()
    }
}

pub struct RowRef<'a> {
    pub table: &'a Table,
    pub i: usize,
}

impl Row for RowRef<'_> {
    fn get(&self, column: &str) -> Option<V> {
        self.table
            .col(column)
            .map(|c| V::from_cell(&self.table.rows[self.i][c]))
    }
}

fn cell_text(c: &Cell) -> Option<String> {
    match V::from_cell(c) {
        V::Null => None,
        V::Text(s) => Some(s),
        V::Num(n) if n.fract() == 0.0 => Some(format!("{}", n as i64)),
        V::Num(n) => Some(n.to_string()),
        V::Bool(b) => Some(b.to_string()),
    }
}

fn cell_num(c: &Cell) -> Option<f64> {
    match c {
        Cell::Int(i) => Some(*i as f64),
        Cell::Float(f) => Some(*f),
        _ => None,
    }
}

/// registry.norm_label: compared ignoring case, punctuation and repeated spaces.
pub fn norm_label(s: &str) -> String {
    let mut out = String::new();
    let mut gap = false;
    for c in s.to_lowercase().chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            if gap && !out.is_empty() {
                out.push(' ');
            }
            gap = false;
            out.push(c);
        } else {
            gap = true;
        }
    }
    out
}

const US_NAMES: &[&str] = &[
    "united states",
    "us",
    "usa",
    "u s",
    "united states of america",
    "national",
    "nation",
];

fn is_us(place: &str) -> bool {
    US_NAMES.contains(&norm_label(place).as_str())
}

/// Does the publisher's place label `value` name the place a clinician asked for?
fn place_matches(value: &str, asked: &str) -> bool {
    label_key(value) == label_key(asked)
        || (is_us(asked) && ["US RESIDENTS", "UNITED STATES"].contains(&label_key(value).as_str()))
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Restated {
    pub value: Option<f64>,
    pub flag: Option<String>,
    pub flag_meaning: Option<String>,
    pub read_at: Option<String>,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct SeriesRow {
    pub source_id: String,
    pub series: String,
    pub condition: String,
    pub measure: String,
    pub place: String,
    pub year: String,
    /// The publisher's number, or none: never a 0 in place of a flag.
    pub value: Option<f64>,
    pub flag: Option<String>,
    pub flag_meaning: Option<String>,
    /// Where a running total was read (the order_by dimension's value, e.g. the MMWR week).
    pub read_at: Option<String>,
    pub observation: String,
    pub restatement: Option<Restated>,
    pub case_status: Option<String>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct SeriesAnswer {
    pub rows: Vec<SeriesRow>,
    pub provenance: Vec<Provenance>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct RateRow {
    pub place: String,
    pub year: String,
    pub condition: String,
    pub count: Option<f64>,
    pub count_flag: Option<String>,
    pub population: Option<f64>,
    pub per: f64,
    pub rate: Option<f64>,
    pub lower: Option<f64>,
    pub upper: Option<f64>,
    pub method: String,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct RateAnswer {
    pub rows: Vec<RateRow>,
    pub provenance: Vec<Provenance>,
}

/// One series to read: a named series, or a generic series bound to one condition label.
struct Plan<'a> {
    ds: &'a Dataset,
    label: String,
    condition: String,
    metric: &'a hdr_registry::semantic::Metric,
    measure: SeriesMeasure,
    filters: BTreeMap<String, FilterValue>,
    location: Option<String>,
    time: String,
    case_status: Option<String>,
}

pub struct Engine {
    pub registry: Registry,
    pub lake: PathBuf,
    cache: Mutex<HashMap<String, Arc<Table>>>,
    parsed: Mutex<HashMap<String, Arc<Expr>>>,
}

impl Engine {
    pub fn new(registry: Registry, lake: PathBuf) -> Engine {
        Engine {
            registry,
            lake,
            cache: Mutex::new(HashMap::new()),
            parsed: Mutex::new(HashMap::new()),
        }
    }

    fn dataset(&self, id: &str) -> Answer<&Dataset> {
        self.registry.get(id).ok_or_else(|| {
            Refusal::new("unknown_dataset", format!("There is no source called {id:?} here. list_sources shows every source that is loaded."))
        })
    }

    /// The snapshot LATEST names, read once and kept in memory.
    pub fn table(&self, id: &str) -> Answer<Arc<Table>> {
        if let Some(t) = self.cache.lock().map_err(|_| busy())?.get(id) {
            return Ok(t.clone());
        }
        let ds = self.dataset(id)?;
        let not_loaded = || {
            Refusal::new("not_loaded", format!("{} isn't loaded in this registry's copy yet, so there are no figures from it to show. A maintainer loads it with `refresh {id}`.", ds.entry.title))
        };
        let (dir, manifest) = hdr_store::latest_snapshot(&self.lake, id)
            .map_err(|_| damaged(ds))?
            .ok_or_else(not_loaded)?;
        let path = dir.join("data.parquet");
        let want = manifest
            .files
            .get("data.parquet")
            .cloned()
            .unwrap_or_default();
        if hdr_store::lake::sha256_file(&path).map_err(|_| damaged(ds))? != want {
            return Err(damaged(ds));
        }
        let rows = read_parquet(&path, &ds.contract).map_err(|_| damaged(ds))?;
        let columns: Vec<String> = ds.contract.columns.iter().map(|c| c.name.clone()).collect();
        let index = columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.clone(), i))
            .collect();
        let t = Arc::new(Table {
            columns,
            rows,
            manifest,
            index,
        });
        self.cache
            .lock()
            .map_err(|_| busy())?
            .insert(id.to_string(), t.clone());
        Ok(t)
    }

    fn predicate(&self, sql: &str) -> Answer<Arc<Expr>> {
        if let Some(e) = self.parsed.lock().map_err(|_| busy())?.get(sql) {
            return Ok(e.clone());
        }
        let e = Arc::new(hdr_sqlguard::parse_predicate(sql).map_err(|_| Refusal::new("internal", "A reviewed filter of this source could not be read; this is a fault in the registry, not in the question.".to_string()))?);
        self.parsed
            .lock()
            .map_err(|_| busy())?
            .insert(sql.to_string(), e.clone());
        Ok(e)
    }

    pub fn provenance(&self, id: &str) -> Answer<Provenance> {
        let ds = self.dataset(id)?;
        let t = self.table(id)?;
        let m = &t.manifest;
        Ok(Provenance {
            source_id: id.to_string(),
            title: ds.entry.title.clone(),
            publisher: ds.entry.publisher.clone(),
            source_urls: m.source_urls.clone(),
            landing_url: ds.entry.source.landing_url.clone(),
            retrieved_at: m.retrieved_at.clone(),
            raw_sha256: m.raw_sha256.clone(),
            snapshot_id: m.snapshot_id.clone(),
            row_count: m.row_count,
            contract_version: m.contract_version.clone(),
            semantic_version: m.semantic_version.clone(),
            licence: ds.entry.licence.plain_name().to_string(),
            citation: ds.entry.citation.trim().to_string(),
            partial: m.partial,
        })
    }

    fn plans(&self, condition: &str, source_id: Option<&str>) -> Vec<Plan<'_>> {
        let q = norm_label(condition);
        let mut out = Vec::new();
        for ds in self.registry.datasets.values() {
            if source_id.is_some_and(|s| s != ds.id()) {
                continue;
            }
            let sem = &ds.semantic;
            let synonyms: Vec<&String> = sem
                .condition_synonyms
                .iter()
                .filter(|s| norm_label(&s.synonym) == q)
                .flat_map(|s| &s.labels)
                .collect();
            // Weekly and age-band series feed check_signal and age_adjust; get_series reads the others.
            for s in sem
                .series
                .iter()
                .filter(|s| s.week_dimension.is_none() && s.age_dimension.is_none())
            {
                let hit = norm_label(&s.condition) == q
                    || norm_label(&s.label) == q
                    || synonyms.iter().any(|l| **l == s.condition);
                if let (true, Some(metric)) = (hit, sem.metric(&s.metric)) {
                    out.push(Plan {
                        ds,
                        label: s.label.clone(),
                        condition: s.condition.clone(),
                        metric,
                        measure: s.measure,
                        filters: s.filters.clone(),
                        location: s.location_dimension.clone(),
                        time: s.time_dimension.clone(),
                        case_status: s.case_status.clone(),
                    });
                }
            }
            if let Some(dim) = &ds.entry.conditions.dimension {
                let named = out.iter().any(|p| p.ds.id() == ds.id());
                for label in ds
                    .entry
                    .conditions
                    .labels
                    .iter()
                    .filter(|l| !named && (norm_label(l) == q || synonyms.contains(l)))
                {
                    for g in sem
                        .generic_series
                        .iter()
                        .filter(|g| g.week_dimension.is_none() && g.age_dimension.is_none())
                    {
                        let Some(metric) = sem.metric(&g.metric) else {
                            continue;
                        };
                        let mut filters = g.filters.clone();
                        filters.insert(dim.clone(), FilterValue::Str(label.clone()));
                        out.push(Plan {
                            ds,
                            label: g
                                .label_template
                                .clone()
                                .unwrap_or_else(|| label.clone())
                                .replace("{label}", label),
                            condition: label.clone(),
                            metric,
                            measure: g.measure,
                            filters,
                            location: g.location_dimension.clone(),
                            time: g.time_dimension.clone(),
                            case_status: g.case_status.clone(),
                        });
                    }
                }
            }
        }
        out
    }

    fn close_spellings(&self, condition: &str) -> Vec<String> {
        let words: Vec<String> = norm_label(condition)
            .split(' ')
            .filter(|w| w.len() > 2)
            .map(String::from)
            .collect();
        let mut out: Vec<String> = self
            .registry
            .datasets
            .values()
            .flat_map(|d| {
                d.semantic
                    .series
                    .iter()
                    .map(|s| s.condition.clone())
                    .chain(d.entry.conditions.labels.iter().cloned())
            })
            .filter(|l| {
                let n = norm_label(l);
                words.iter().any(|w| n.contains(w.as_str()))
            })
            .collect();
        out.sort();
        out.dedup();
        out.truncate(10);
        out
    }

    /// get_series: observed values per place and year, each with its flag, read the way its metric says.
    pub fn get_series(
        &self,
        condition: &str,
        locations: &[String],
        year_start: Option<i64>,
        year_end: Option<i64>,
        source_id: Option<&str>,
    ) -> Answer<SeriesAnswer> {
        if condition.trim().is_empty() {
            return Err(Refusal::new("no_condition", "Name the condition, for example \"Candida auris, clinical\"; describe_dataset lists each source's condition labels."));
        }
        if let Some(s) = source_id {
            self.dataset(s)?;
        }
        let plans = self.plans(condition, source_id);
        if plans.is_empty() {
            let near = self.close_spellings(condition);
            let tail = if near.is_empty() {
                "search_datasets finds the sources that cover a topic.".to_string()
            } else {
                format!("Close spellings: {}.", near.join("; "))
            };
            return Err(Refusal::new(
                "unknown_condition",
                format!("No loaded source has a series for {condition:?}. {tail}"),
            ));
        }
        let mut rows = Vec::new();
        let mut provenance: Vec<Provenance> = Vec::new();
        let mut notes = Vec::new();
        for p in &plans {
            let t = match self.table(p.ds.id()) {
                Ok(t) => t,
                Err(e) if e.code == "not_loaded" => {
                    notes.push(e.message);
                    continue;
                }
                Err(e) => return Err(e),
            };
            let got = self.read_plan(p, &t, locations, year_start, year_end)?;
            if !got.is_empty() && !provenance.iter().any(|x| x.source_id == p.ds.id()) {
                provenance.push(self.provenance(p.ds.id())?);
            }
            rows.extend(got);
        }
        if rows.is_empty() {
            let places = if locations.is_empty() {
                "any place".to_string()
            } else {
                locations.join(", ")
            };
            notes.push(format!("The loaded copy has no rows for {condition} in {places} for those years; describe_dataset shows the places and years each source holds."));
        }
        if p_partial(&provenance) {
            notes.push(
                "This copy is a partial development sample, not the publisher's full table.".into(),
            );
        }
        Ok(SeriesAnswer {
            rows,
            provenance,
            notes,
        })
    }

    fn read_plan(
        &self,
        p: &Plan<'_>,
        t: &Table,
        locations: &[String],
        year_start: Option<i64>,
        year_end: Option<i64>,
    ) -> Answer<Vec<SeriesRow>> {
        let ds = p.ds;
        let sem = &ds.semantic;
        let col_of = |dim: &str| sem.dimension(dim).map(|d| d.column.clone());
        let internal = |what: &str| {
            Refusal::new("internal", format!("{} declares {what}, which the registry can't read; this is a fault in the registry, not in the question.", ds.id()))
        };
        let measure = sem
            .measure(&p.metric.measure)
            .ok_or_else(|| internal("an unknown measure"))?;
        let mcol = t
            .col(&measure.column)
            .ok_or_else(|| internal("an unknown measure column"))?;
        let time_col = t
            .col(&col_of(&p.time).ok_or_else(|| internal("an unknown time dimension"))?)
            .ok_or_else(|| internal("an unknown time column"))?;
        let loc_col = match &p.location {
            Some(d) => Some(
                t.col(&col_of(d).ok_or_else(|| internal("an unknown place dimension"))?)
                    .ok_or_else(|| internal("an unknown place column"))?,
            ),
            None => None,
        };
        if loc_col.is_none() && !locations.is_empty() && !locations.iter().any(|l| is_us(l)) {
            return Ok(vec![]);
        }
        let order_col = match &p.metric.order_by {
            Some(d) => t.col(&col_of(d).ok_or_else(|| internal("an unknown order"))?),
            None => None,
        };
        let mut filters: Vec<(usize, Vec<String>)> = Vec::new();
        for (dim, v) in &p.filters {
            let c = t
                .col(&col_of(dim).ok_or_else(|| internal("a filter on an unknown dimension"))?)
                .ok_or_else(|| internal("a filter on an unknown column"))?;
            filters.push((c, v.values()));
        }
        let preds: Vec<Arc<Expr>> = p
            .metric
            .filters
            .iter()
            .map(|f| self.predicate(f))
            .collect::<Result<_, _>>()?;
        let total = match (&ds.contract.total_rows, p.metric.exclude_total_rows) {
            (Some(tr), true) => Some(self.predicate(tr)?),
            _ => None,
        };
        let flag_col = ds
            .contract
            .flag_column(&measure.column)
            .and_then(|f| t.col(&f.name));
        let codes: HashMap<String, String> = ds
            .contract
            .flag_column(&measure.column)
            .map(|f| f.flag_codes.iter().cloned().collect())
            .unwrap_or_default();
        let restated = p
            .metric
            .restated_by
            .as_ref()
            .and_then(|r| sem.measure(&r.measure))
            .and_then(|m| t.col(&m.column));
        let restated_flag = p
            .metric
            .restated_by
            .as_ref()
            .and_then(|r| sem.measure(&r.measure))
            .and_then(|m| ds.contract.flag_column(&m.column))
            .and_then(|f| t.col(&f.name));
        let single_value: Vec<usize> = p
            .metric
            .single_value_of
            .iter()
            .filter_map(|d| col_of(d))
            .filter_map(|c| t.col(&c))
            .collect();

        // The rows the series reads, before the year range (a restatement reads the next year's table).
        let mut kept: Vec<usize> = Vec::new();
        'rows: for i in 0..t.rows.len() {
            let r = &t.rows[i];
            for (c, vals) in &filters {
                if !cell_text(&r[*c]).is_some_and(|v| vals.contains(&v)) {
                    continue 'rows;
                }
            }
            let rr = RowRef { table: t, i };
            if let Some(tr) = &total {
                if eval(tr, &rr)
                    .map_err(|_| internal("a totalRows rule"))?
                    .truthy()
                {
                    continue;
                }
            }
            for pr in &preds {
                if !eval(pr, &rr)
                    .map_err(|_| internal("a metric filter"))?
                    .truthy()
                {
                    continue 'rows;
                }
            }
            if let Some(lc) = loc_col {
                let place = cell_text(&r[lc]).unwrap_or_default();
                if !locations.is_empty() && !locations.iter().any(|l| place_matches(&place, l)) {
                    continue;
                }
            }
            kept.push(i);
        }
        let year_of = |i: usize| cell_text(&t.rows[i][time_col]).unwrap_or_default();
        let place_of = |i: usize| {
            loc_col
                .and_then(|c| cell_text(&t.rows[i][c]))
                .unwrap_or_else(|| "United States".into())
        };
        let order_of = |i: usize| {
            order_col
                .and_then(|c| {
                    cell_num(&t.rows[i][c])
                        .or_else(|| cell_text(&t.rows[i][c]).and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0)
        };
        let mut groups: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
        for &i in &kept {
            let y = year_of(i);
            let yn: Option<i64> = y.parse().ok();
            if year_start.is_some_and(|s| yn.is_some_and(|y| y < s))
                || year_end.is_some_and(|e| yn.is_some_and(|y| y > e))
            {
                continue;
            }
            groups
                .entry((label_key(&place_of(i)), y))
                .or_default()
                .push(i);
        }
        let flag_at = |i: usize, fc: Option<usize>| fc.and_then(|c| cell_text(&t.rows[i][c]));
        let meaning = |f: &Option<String>| f.as_ref().and_then(|f| codes.get(f).cloned());
        let mut out = Vec::new();
        for ((key, year), mut idx) in groups {
            idx.sort_by(|a, b| order_of(*a).total_cmp(&order_of(*b)));
            let last = *idx.last().unwrap_or(&0);
            let place = place_of(last);
            let mut notes = Vec::new();
            let (value, at, observation) = match p.metric.aggregation {
                Aggregation::CumulativeLatest => {
                    let with = idx
                        .iter()
                        .rev()
                        .find(|i| cell_num(&t.rows[**i][mcol]).is_some())
                        .copied();
                    let at = with.unwrap_or(last);
                    (
                        with.and_then(|i| cell_num(&t.rows[i][mcol])),
                        at,
                        "year_end_ytd",
                    )
                }
                Aggregation::Sum | Aggregation::None => {
                    if !single_value.is_empty() {
                        let top = order_of(last);
                        idx.retain(|i| order_of(*i) == top || order_col.is_none());
                    }
                    let nums: Vec<f64> = idx
                        .iter()
                        .filter_map(|i| cell_num(&t.rows[*i][mcol]))
                        .collect();
                    let missing = idx.len() - nums.len();
                    if missing > 0 && !nums.is_empty() {
                        notes.push(format!("{missing} of the {} rows added up have no number; only the reported values are added.", idx.len()));
                    }
                    (
                        if nums.is_empty() {
                            None
                        } else {
                            Some(nums.iter().sum())
                        },
                        last,
                        "value",
                    )
                }
            };
            // A flag explains a count left empty; beside a number it is not repeated (NNDSS writes '-' beside counts
            // through 2024, which would read as "no reported cases" next to a figure).
            let flag = if value.is_none() {
                flag_at(at, flag_col)
            } else {
                None
            };
            if value.is_none() {
                let f = flag.clone().unwrap_or_else(|| "none".into());
                notes.push(format!("No number is published here (flag {f}{}); it is shown as published, never as 0.", meaning(&flag).map(|m| format!(": {m}")).unwrap_or_default()));
            }
            let restatement = match (restated, year.parse::<i64>()) {
                (Some(rc), Ok(y)) => {
                    let next = (y + 1).to_string();
                    let mut later: Vec<usize> = kept
                        .iter()
                        .copied()
                        .filter(|i| year_of(*i) == next && label_key(&place_of(*i)) == key)
                        .collect();
                    later.sort_by(|a, b| order_of(*a).total_cmp(&order_of(*b)));
                    later.iter().rev().find(|i| cell_num(&t.rows[**i][rc]).is_some()).or(later.last()).map(|&i| {
                        let v = cell_num(&t.rows[i][rc]);
                        let f = if v.is_none() { flag_at(i, restated_flag) } else { None };
                        Restated {
                            value: v,
                            flag_meaning: meaning(&f),
                            flag: f,
                            read_at: order_col.and_then(|c| cell_text(&t.rows[i][c])).map(|w| format!("{next} table, week {w}")),
                            note: "subsequent_year_restatement: the next year's table printing this year's total again; an unverified restatement, not a final count, shown beside the year's own figure and never in its place".into(),
                        }
                    })
                }
                _ => None,
            };
            out.push(SeriesRow {
                source_id: ds.id().to_string(),
                series: p.label.clone(),
                condition: p.condition.clone(),
                measure: p.measure.as_str().to_string(),
                place,
                year,
                value,
                flag_meaning: meaning(&flag),
                flag,
                read_at: if matches!(p.metric.aggregation, Aggregation::CumulativeLatest) {
                    order_col
                        .and_then(|c| cell_text(&t.rows[at][c]))
                        .map(|w| format!("week {w}"))
                } else {
                    None
                },
                observation: observation.into(),
                restatement,
                case_status: p.case_status.clone(),
                notes,
            });
        }
        Ok(out)
    }

    /// get_rate: crude rate per 100,000 (count / Census population) with the exact Poisson 95% interval.
    pub fn get_rate(&self, condition: &str, year: i64, locations: &[String]) -> Answer<RateAnswer> {
        if locations.is_empty() {
            return Err(Refusal::new(
                "no_place",
                "Name at least one place, for example [\"Michigan\"].",
            ));
        }
        let counts = self.get_series(condition, locations, Some(year), Some(year), None)?;
        let pops = self
            .get_series("population", locations, Some(year), Some(year), None)
            .unwrap_or(SeriesAnswer {
                rows: vec![],
                provenance: vec![],
                notes: vec![],
            });
        let mut rows = Vec::new();
        for r in counts
            .rows
            .iter()
            .filter(|r| matches!(r.measure.as_str(), "cases" | "deaths" | "hospitalized"))
        {
            let pop = pops
                .rows
                .iter()
                .find(|p| {
                    label_key(&p.place) == label_key(&r.place)
                        || (is_us(&p.place) && place_matches(&r.place, "United States"))
                })
                .and_then(|p| p.value);
            let mut notes = r.notes.clone();
            let (mut rate, mut lower, mut upper) = (None, None, None);
            match (r.value, pop) {
                (Some(c), Some(n)) if c >= 0.0 && c.fract() == 0.0 && n > 0.0 => {
                    let e = hdr_stats::crude_rate(c as u64, n, 100_000.0, 0.95).map_err(|e| Refusal::new("internal", e.0))?;
                    (rate, lower, upper) = (Some(e.value), Some(e.lower), Some(e.upper));
                }
                (None, _) => notes.push("No rate is worked out: the publisher gives no number for this count.".into()),
                (_, None) => notes.push(format!("No rate is worked out: the registry has no Census population for {} in {year}.", r.place)),
                _ => notes.push("No rate is worked out: the count or population can't be used as one.".into()),
            }
            if r.condition.to_lowercase().contains("screening") {
                notes.push("Screening detections, not incidence: a rate of them is not how common the disease is.".into());
            }
            rows.push(RateRow {
                place: r.place.clone(),
                year: r.year.clone(),
                condition: r.series.clone(),
                count: r.value,
                count_flag: r.flag.clone(),
                population: pop,
                per: 100_000.0,
                rate,
                lower,
                upper,
                method: "crude rate per 100,000 (count / Census population), exact Poisson 95% interval; not age-standardised".into(),
                notes,
            });
        }
        let mut provenance = counts.provenance;
        for p in pops.provenance {
            if !provenance.iter().any(|x| x.source_id == p.source_id) {
                provenance.push(p);
            }
        }
        Ok(RateAnswer { rows, provenance })
    }

    /// list_sources: one short row per catalogued source, with whether a copy is loaded.
    pub fn list_sources(&self) -> Vec<serde_json::Value> {
        self.registry
            .datasets
            .values()
            .map(|d| {
                let e = &d.entry;
                let loaded = self.table(d.id()).ok();
                serde_json::json!({
                    "source_id": e.id, "title": e.title, "agency": e.agency,
                    "years": format!("{}–{}", e.years.start, e.years.end.map_or("now".to_string(), |y| y.to_string())),
                    "geography": e.geography, "refresh": e.refresh.as_str(), "status": e.status.as_str(),
                    "licence": e.licence.plain_name(), "tier": e.tier(),
                    "loaded": loaded.is_some(),
                    "retrieved_at": loaded.as_ref().map(|t| t.manifest.retrieved_at.clone()),
                    "row_count": loaded.as_ref().map(|t| t.manifest.row_count),
                })
            })
            .collect()
    }

    /// describe_dataset: one source in clinical words.
    pub fn describe_dataset(&self, id: &str) -> Answer<serde_json::Value> {
        let d = self.dataset(id)?;
        let e = &d.entry;
        let mut labels: Vec<String> = d
            .semantic
            .series
            .iter()
            .map(|s| s.condition.clone())
            .chain(e.conditions.labels.iter().cloned())
            .collect();
        labels.sort();
        labels.dedup();
        let loaded = self.table(id).ok();
        Ok(serde_json::json!({
            "source_id": e.id, "title": e.title, "agency": e.agency, "publisher": e.publisher, "grain": e.grain,
            "years": {"start": e.years.start, "end": e.years.end}, "geography": e.geography,
            "condition_labels": labels,
            "columns": d.contract.columns.iter().map(|c| serde_json::json!({"name": c.name, "type": c.physical_type, "description": c.description, "flag_codes": c.flag_codes.iter().cloned().collect::<BTreeMap<_, _>>()})).collect::<Vec<_>>(),
            "caveats": e.caveats, "licence": e.licence.plain_name(), "citation": e.citation.trim(),
            "loaded_rows": loaded.as_ref().map(|t| t.manifest.row_count),
            "contract_status": d.contract.status,
        }))
    }

    /// query_sql: one read-only SELECT, guarded by hdr-sqlguard, run by the SQL subset in `sql`.
    pub fn query_sql(&self, text: &str) -> Answer<sql::SqlAnswer> {
        sql::run(self, text)
    }
}

fn p_partial(p: &[Provenance]) -> bool {
    p.iter().any(|x| x.partial)
}

fn busy() -> Refusal {
    Refusal::new(
        "busy",
        "The registry is busy with another request; ask again in a moment.",
    )
}

fn damaged(ds: &Dataset) -> Refusal {
    Refusal::new("damaged", format!("The registry's copy of {} doesn't match its own record (a file is missing or was changed), so no figure from it is shown. A maintainer refreshes the source to rebuild it.", ds.entry.title))
}

fn read_parquet(
    path: &std::path::Path,
    contract: &hdr_registry::Contract,
) -> Result<Vec<Vec<Cell>>, String> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType,
    };
    use arrow_array::Array;
    let f = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)
        .map_err(|e| e.to_string())?
        .build()
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in reader {
        let b = batch.map_err(|e| e.to_string())?;
        if b.num_columns() != contract.columns.len() {
            return Err("the snapshot's columns differ from the contract's".into());
        }
        let start = rows.len();
        rows.extend((0..b.num_rows()).map(|_| Vec::with_capacity(contract.columns.len())));
        for (ci, c) in contract.columns.iter().enumerate() {
            let a = b.column(ci);
            for r in 0..b.num_rows() {
                let cell = if a.is_null(r) {
                    Cell::Null
                } else {
                    match c.physical_type.as_str() {
                        "BIGINT" => Cell::Int(a.as_primitive::<Int64Type>().value(r)),
                        "INTEGER" => Cell::Int(i64::from(a.as_primitive::<Int32Type>().value(r))),
                        "DOUBLE" => Cell::Float(a.as_primitive::<Float64Type>().value(r)),
                        "DATE" => Cell::Date(a.as_primitive::<Date32Type>().value(r)),
                        "TIMESTAMP" => {
                            Cell::Timestamp(a.as_primitive::<TimestampMicrosecondType>().value(r))
                        }
                        "BOOLEAN" => Cell::Bool(a.as_boolean().value(r)),
                        _ => Cell::Text(a.as_string::<i32>().value(r).to_string()),
                    }
                };
                rows[start + r].push(cell);
            }
        }
    }
    Ok(rows)
}
