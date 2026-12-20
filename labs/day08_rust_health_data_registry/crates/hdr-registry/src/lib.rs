//! A port of registry.py's load path: every catalog entry, its ODCS contract and its semantic model are read
//! strictly and cross-checked, and a registry that fails any check doesn't load (the Python's `validate`).
//!
//! What is checked here and what is not is listed in the lab's README; in short, the document shapes are strict
//! end to end, and the cross-checks of `_cross_check`, `_check_hosts_agree` and `_check_entities` are ported,
//! while the owner-decision log, the go-live state, contract history, coverage, conformed dimensions, quality
//! rules and the adapter config blocks' own schemas are not.

pub mod catalog;
pub mod contract;
pub mod semantic;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

pub use catalog::CatalogEntry;
pub use contract::{parse_contract, Column, Contract, Role};
pub use semantic::SemanticModel;

use semantic::{Aggregation, DimType, EntityType, FilterValue, Grain, MeasureKind};

#[derive(Debug, Clone, PartialEq)]
pub struct RegistryError(pub String);

impl fmt::Display for RegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for RegistryError {}

#[derive(Debug, Clone)]
pub struct Dataset {
    pub entry: CatalogEntry,
    pub contract: Contract,
    pub semantic: SemanticModel,
    pub contract_sha256: String,
}

impl Dataset {
    pub fn id(&self) -> &str {
        &self.entry.id
    }
}

#[derive(Debug, Clone)]
pub struct Registry {
    pub root: PathBuf,
    pub datasets: BTreeMap<String, Dataset>,
}

impl Registry {
    pub fn get(&self, id: &str) -> Option<&Dataset> {
        self.datasets.get(id)
    }
}

fn read_yaml(path: &Path) -> Result<serde_yaml::Value, RegistryError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| RegistryError(format!("{}: {e}", path.display())))?;
    serde_yaml::from_str(&text)
        .map_err(|e| RegistryError(format!("{}: not valid YAML: {e}", path.display())))
}

fn file_name(p: &Path) -> String {
    p.file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// registry.load_dataset: one catalog file, its contract and semantic model, cross-checked.
pub fn load_dataset(root: &Path, entry_path: &Path) -> Result<Dataset, RegistryError> {
    let name = file_name(entry_path);
    let entry = CatalogEntry::parse(read_yaml(entry_path)?, &name)?;
    let stem = entry_path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    if entry.id != stem {
        return Err(RegistryError(format!(
            "{name}: id {:?} must equal the file name",
            entry.id
        )));
    }
    let contract_path = root.join(&entry.contract);
    let semantic_path = root.join(&entry.semantic_model);
    for (p, rel) in [
        (&contract_path, &entry.contract),
        (&semantic_path, &entry.semantic_model),
    ] {
        if !p.is_file() {
            return Err(RegistryError(format!("{}: missing {rel}", entry.id)));
        }
    }
    let contract = parse_contract(&read_yaml(&contract_path)?, &entry.id)?;
    let semantic: SemanticModel = serde_yaml::from_value(read_yaml(&semantic_path)?)
        .map_err(|e| RegistryError(format!("{}: {e}", file_name(&semantic_path))))?;
    semantic
        .check()
        .map_err(|e| RegistryError(format!("{}: {e}", file_name(&semantic_path))))?;
    cross_check(&entry, &contract, &semantic)?;
    let bytes = std::fs::read(&contract_path).map_err(|e| RegistryError(e.to_string()))?;
    let contract_sha256 = hex(&Sha256::digest(&bytes));
    Ok(Dataset {
        entry,
        contract,
        semantic,
        contract_sha256,
    })
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// registry.load_registry: every catalog/*.yaml under `root`, in file-name order, then the registry-wide checks.
pub fn load_registry(root: &Path) -> Result<Registry, RegistryError> {
    let catalog_dir = root.join("catalog");
    if !catalog_dir.is_dir() {
        return Err(RegistryError(format!(
            "no catalog/ directory under {}",
            root.display()
        )));
    }
    let mut paths: Vec<PathBuf> = std::fs::read_dir(&catalog_dir)
        .map_err(|e| RegistryError(e.to_string()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .collect();
    paths.sort();
    let mut datasets = BTreeMap::new();
    for p in &paths {
        let ds = load_dataset(root, p)?;
        datasets.insert(ds.entry.id.clone(), ds);
    }
    check_hosts_agree(&datasets)?;
    check_entities(&datasets)?;
    Ok(Registry {
        root: root.to_path_buf(),
        datasets,
    })
}

/// Every dataset file loaded on its own, for `validate`: one verdict per catalog file, as the Python prints them.
pub fn validate_each(root: &Path) -> Vec<(String, Result<(), RegistryError>)> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(root.join("catalog"))
        .map(|rd| {
            rd.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
                .collect()
        })
        .unwrap_or_default();
    paths.sort();
    paths
        .iter()
        .map(|p| (file_name(p), load_dataset(root, p).map(|_| ())))
        .collect()
}

/// registry.spelling_key: letters and digits only, lower case.
pub fn spelling_key(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .collect()
}

fn filter_pins(filters: &[String], sem: &SemanticModel) -> HashSet<String> {
    let mut cols = HashSet::new();
    for f in filters {
        if let Ok(e) = hdr_sqlguard::parse_predicate(f) {
            cols.extend(hdr_sqlguard::predicate::pinned_columns(&e));
        }
    }
    sem.dimensions
        .iter()
        .filter(|d| cols.contains(&d.column.to_lowercase()))
        .map(|d| d.name.clone())
        .collect()
}

fn is_single_value(v: &FilterValue) -> bool {
    !matches!(v, FilterValue::List(xs) if xs.len() != 1)
}

/// registry.unpinned_non_additive: the non-additive dimensions a summed metric would add across.
pub fn unpinned_non_additive(
    sem: &SemanticModel,
    metric: &semantic::Metric,
    pinned: &[String],
) -> Vec<String> {
    if metric.aggregation != Aggregation::Sum {
        return vec![];
    }
    let mut fixed: HashSet<String> = pinned.iter().cloned().collect();
    fixed.extend(filter_pins(&metric.filters, sem));
    sem.dimensions
        .iter()
        .filter(|d| d.non_additive == Some(true) && !fixed.contains(&d.name))
        .map(|d| d.name.clone())
        .collect()
}

fn held(filters: &BTreeMap<String, FilterValue>, grouped: [Option<&String>; 4]) -> Vec<String> {
    filters
        .iter()
        .filter(|(_, v)| is_single_value(v))
        .map(|(k, _)| k.clone())
        .chain(grouped.into_iter().flatten().cloned())
        .collect()
}

const RELEASE_TYPES: &[&str] = &["DATE", "TIMESTAMP", "TIMESTAMPTZ", "INTEGER", "BIGINT"];
const COVARIATE: &str = "covariate";

fn err<T>(s: String) -> Result<T, RegistryError> {
    Err(RegistryError(s))
}

fn yaml_str(v: Option<&serde_yaml::Value>) -> Option<String> {
    v.filter(|v| !v.is_null()).map(contract::py_str)
}

/// registry._cross_check, in the Python's order (the checks listed in the README as not ported are skipped).
pub fn cross_check(
    entry: &CatalogEntry,
    c: &Contract,
    sem: &SemanticModel,
) -> Result<(), RegistryError> {
    let id = &entry.id;
    if &sem.dataset != id {
        return err(format!(
            "{id}: semantic model names dataset {:?}",
            sem.dataset
        ));
    }
    let crosswalk: HashMap<&str, (&str, Option<&str>)> = entry
        .gbd
        .causes
        .iter()
        .map(|g| {
            (
                g.condition.as_str(),
                (g.cause.as_str(), g.pathogen.as_deref()),
            )
        })
        .collect();
    if let Some(serde_yaml::Value::Sequence(items)) = c.custom.get("gbdScope") {
        for item in items {
            let scoped = yaml_str(item.get("condition")).unwrap_or_default();
            let cause = yaml_str(item.get("gbdCause")).unwrap_or_default();
            let pathogen = yaml_str(item.get("gbdPathogen"));
            if crosswalk.get(scoped.as_str()) != Some(&(cause.as_str(), pathogen.as_deref())) {
                return err(format!(
                    "{id}: the contract's gbdScope declares {scoped:?} against GBD {cause:?}, but the catalog's gbd.causes disagrees; keep the two the same"
                ));
            }
        }
    }
    let mut answered: HashSet<&str> = sem.series.iter().map(|s| s.condition.as_str()).collect();
    if !sem.generic_series.is_empty() {
        answered.extend(entry.conditions.labels.iter().map(String::as_str));
    }
    let unknown: Vec<&String> = entry
        .condition_caveats
        .keys()
        .filter(|k| !answered.contains(k.as_str()))
        .collect();
    if !unknown.is_empty() {
        return err(format!(
            "{id}: condition_caveats names {unknown:?}, which no series answers"
        ));
    }
    let tier = entry.tier();
    if let Some(r) = c.custom.get("redistribution") {
        let truthy = matches!(r, serde_yaml::Value::Bool(true))
            || matches!(r, serde_yaml::Value::String(s) if !s.is_empty());
        if truthy != entry.licence.redistribution {
            return err(format!(
                "{id}: the contract and the catalog disagree on redistribution"
            ));
        }
    }
    if let Some(t) = c.custom.get("tier") {
        if t.as_str() != Some(tier) {
            return err(format!(
                "{id}: the contract says tier {:?} but the catalog says {tier:?}",
                contract::py_str(t)
            ));
        }
    }
    if tier == "private" && c.custom.get("tier").and_then(|v| v.as_str()) != Some("private") {
        return err(format!(
            "{id}: a private-store source's contract must say tier: private too"
        ));
    }
    let listed: HashSet<&str> = entry.conditions.labels.iter().map(String::as_str).collect();
    let own: HashSet<String> = listed.iter().map(|x| spelling_key(x)).collect();
    for syn in &sem.condition_synonyms {
        if let Some(u) = syn.labels.iter().find(|x| !listed.contains(x.as_str())) {
            return err(format!(
                "{id}: condition synonym {:?} names {u:?}, which is not in the catalog's conditions.labels",
                syn.synonym
            ));
        }
        if own.contains(&spelling_key(&syn.synonym)) {
            return err(format!(
                "{id}: condition synonym {:?} is already one of the publisher's own labels",
                syn.synonym
            ));
        }
    }
    let cols = c.column_names();
    if let Some(t) = &c.total_rows {
        hdr_sqlguard::check_predicate(t, &cols, &format!("{id}: totalRows"))
            .map_err(RegistryError)?;
    }
    for m in &sem.metrics {
        for f in &m.filters {
            hdr_sqlguard::check_predicate(f, &cols, &format!("{id}: metric {} filter", m.name))
                .map_err(RegistryError)?;
        }
    }
    for d in &sem.dimensions {
        let Some(col) = c.column(&d.column) else {
            return err(format!(
                "{id}: dimension {} uses unknown column {}",
                d.name, d.column
            ));
        };
        if d.separator.is_some() && col.physical_type != "VARCHAR" {
            return err(format!("{id}: dimension {} holds several values a row (separator), so its column {} is text (VARCHAR)", d.name, d.column));
        }
    }
    let mut keys = c.primary_key();
    for ent in &sem.entities {
        if let Some(u) = ent.columns.iter().find(|x| !cols.contains(*x)) {
            return err(format!("{id}: entity {} uses unknown column {u}", ent.name));
        }
        let mut mine = ent.columns.clone();
        mine.sort();
        let mut theirs = keys.clone();
        theirs.sort();
        if ent.type_ == EntityType::Primary && mine != theirs {
            return err(format!(
                "{id}: primary entity {} is {}, but the contract's primary key differs",
                ent.name,
                ent.columns.join(", ")
            ));
        }
    }
    for m in &sem.metrics {
        let Some(rel) = &m.newest_release else {
            continue;
        };
        let col = sem.dimension(rel).and_then(|d| c.column(&d.column));
        if !col
            .is_some_and(|col| RELEASE_TYPES.contains(&col.physical_type.as_str()) && col.required)
        {
            return err(format!("{id}: metric {}'s newest_release column must be required and a time or integer type", m.name));
        }
    }
    for m in &sem.measures {
        let Some(col) = c.column(&m.column) else {
            return err(format!(
                "{id}: measure {} uses unknown column {}",
                m.name, m.column
            ));
        };
        if m.kind == MeasureKind::RecordCount {
            if m.entity.is_none() && keys != [m.column.clone()] {
                return err(format!("{id}: record_count measure {} must count the contract's one-column primary key", m.name));
            }
        } else if col.role != Role::Measure {
            return err(format!(
                "{id}: measure {} column {} is not a measure in the contract",
                m.name, m.column
            ));
        }
        if let Some(sup) = &m.suppressed {
            let ok = c.unreliable_kind == "publisher_suppressed"
                && c.unreliable_threshold
                    .is_some_and(|t| (sup.high as f64) == t - 1.0);
            if !ok {
                return err(format!("{id}: measure {} declares suppressed {} to {}, but the contract's unreliableRule is {}", m.name, sup.low, sup.high, c.unreliable_kind));
            }
            if !cols.contains(&sup.flag) {
                return err(format!(
                    "{id}: measure {} names suppressed flag {}, not a contract column",
                    m.name, sup.flag
                ));
            }
        }
    }
    keys.clear();
    let years: HashSet<&str> = sem
        .dimensions
        .iter()
        .filter(|d| d.type_ == DimType::Time && d.grain == Some(Grain::Year))
        .map(|d| d.column.as_str())
        .collect();
    for col in &c.columns {
        if col.period_through.is_some() && !years.contains(col.name.as_str()) {
            return err(format!("{id}: {} declares periodThrough, which only a yearly time dimension of the semantic model reads", col.name));
        }
    }
    if let Some(loc) = &entry.gbd.location_column {
        if !cols.contains(loc) {
            return err(format!(
                "{id}: gbd.location_column {loc} is not a contract column"
            ));
        }
    }
    let cond = &entry.conditions;
    if let Some(cd) = &cond.dimension {
        if !sem
            .dimension(cd)
            .is_some_and(|d| d.type_ == DimType::Categorical)
        {
            return err(format!("{id}: conditions.dimension {cd:?} is not a categorical dimension of the semantic model"));
        }
    }
    if !sem.generic_series.is_empty() && cond.dimension.is_none() {
        return err(format!("{id}: generic_series needs conditions.dimension, the dimension each label is pinned on"));
    }
    for g in &sem.generic_series {
        if let Some(cd) = &cond.dimension {
            if g.filters.contains_key(cd) {
                return err(format!(
                    "{id}: a generic series may not fix {cd}; the label asked for pins it"
                ));
            }
        }
    }
    let mut to_check: Vec<(String, &str, Vec<String>)> = sem
        .series
        .iter()
        .map(|s| {
            let grouped = [
                Some(&s.time_dimension),
                s.location_dimension.as_ref(),
                s.week_dimension.as_ref(),
                s.age_dimension.as_ref(),
            ];
            (
                s.label.clone(),
                s.metric.as_str(),
                held(&s.filters, grouped),
            )
        })
        .collect();
    for g in &sem.generic_series {
        let grouped = [
            Some(&g.time_dimension),
            g.location_dimension.as_ref(),
            g.week_dimension.as_ref(),
            g.age_dimension.as_ref(),
        ];
        let mut h = held(&g.filters, grouped);
        h.extend(cond.dimension.clone());
        let label = g
            .label_template
            .clone()
            .unwrap_or_else(|| "(any catalogued condition)".into());
        to_check.push((label, g.metric.as_str(), h));
    }
    for (label, metric, h) in &to_check {
        let Some(m) = sem.metric(metric) else {
            return err(format!(
                "{id}: series {label} names unknown metric {metric}"
            ));
        };
        let loose = unpinned_non_additive(sem, m, h);
        if !loose.is_empty() {
            return err(format!("{id}: series {label} adds up {metric} across {}, whose values overlap or count different things; filter each to one value", loose.join(", ")));
        }
    }
    check_additive_needs_totals_excluded(id, c, sem)?;
    check_covariate(entry, sem)?;
    let label_col = cond
        .dimension
        .as_ref()
        .and_then(|d| sem.dimension(d))
        .map(|d| d.column.as_str());
    for col in &c.columns {
        if let Some(f) = &col.flag_for {
            if !cols.contains(f) {
                return err(format!("{id}: {} flags unknown column {f}", col.name));
            }
        }
        if !col.flag_codes.is_empty() && col.flag_for.is_none() {
            return err(format!(
                "{id}: {} lists flagCodes but flags no column (flagFor)",
                col.name
            ));
        }
        if !col.code_list.is_empty() {
            return err(format!(
                "{id}: {} declares codeList, which is for the project's own records",
                col.name
            ));
        }
        if !col.label_links.is_empty() {
            if Some(col.name.as_str()) != label_col {
                return err(format!(
                    "{id}: {} declares labelCrosswalk, which belongs on the condition column",
                    col.name
                ));
            }
            if let Some(u) = col
                .label_links
                .iter()
                .flat_map(|(e, l)| std::iter::once(e).chain(l))
                .find(|x| !listed.contains(x.as_str()))
            {
                return err(format!("{id}: labelCrosswalk names {u:?}, which is not in the catalog's conditions.labels"));
            }
        }
        if !col.not_incidence.is_empty() {
            if Some(col.name.as_str()) != label_col {
                return err(format!(
                    "{id}: {} declares notIncidence, which belongs on the condition column",
                    col.name
                ));
            }
            if let Some((u, _)) = col
                .not_incidence
                .iter()
                .find(|(l, _)| !listed.contains(l.as_str()))
            {
                return err(format!("{id}: notIncidence names {u:?}, which is not in the catalog's conditions.labels"));
            }
        }
    }
    for col in &c.columns {
        let declared: HashSet<&str> = col.not_incidence.iter().map(|(l, _)| l.as_str()).collect();
        if let Some((u, _)) = col
            .not_incidence_label
            .iter()
            .find(|(l, _)| !declared.contains(l.as_str()))
        {
            return err(format!("{id}: notIncidenceLabel names {u:?}, which notIncidence on the same column doesn't declare"));
        }
        for (label, other) in &col.incidence_counterpart {
            if !declared.contains(label.as_str()) {
                return err(format!("{id}: incidenceCounterpart names {label:?}, which notIncidence on the same column doesn't declare"));
            }
            if !listed.contains(other.as_str()) || declared.contains(other.as_str()) {
                return err(format!("{id}: incidenceCounterpart gives {other:?} for {label:?}; it must be a catalogued condition label that is not itself declared notIncidence"));
            }
            let generic: HashSet<&str> = sem
                .generic_series
                .iter()
                .map(|g| g.metric.as_str())
                .collect();
            for ser in sem.series.iter().filter(|s| &s.condition == label) {
                if !generic.contains(ser.metric.as_str())
                    && !sem
                        .series
                        .iter()
                        .any(|o| &o.condition == other && o.metric == ser.metric)
                {
                    return err(format!("{id}: incidenceCounterpart gives {other:?} for {label:?}, but the semantic model has no {other:?} series on {}", ser.metric));
                }
            }
        }
    }
    Ok(())
}

fn check_additive_needs_totals_excluded(
    id: &str,
    c: &Contract,
    sem: &SemanticModel,
) -> Result<(), RegistryError> {
    let Some(total) = &c.total_rows else {
        return Ok(());
    };
    let tested = hdr_sqlguard::parse_predicate(total)
        .map(|e| hdr_sqlguard::predicate::columns_read(&e))
        .unwrap_or_default();
    for m in &sem.metrics {
        if m.aggregation != Aggregation::Sum || m.exclude_total_rows {
            continue;
        }
        let pins = filter_pins(&m.filters, sem);
        if pins.iter().any(|d| {
            sem.dimension(d)
                .is_some_and(|d| tested.contains(&d.column.to_lowercase()))
        }) {
            continue;
        }
        let loose: Vec<&str> = sem
            .dimensions
            .iter()
            .filter(|d| {
                d.type_ == DimType::Categorical
                    && d.non_additive == Some(false)
                    && !pins.contains(&d.name)
            })
            .map(|d| d.name.as_str())
            .collect();
        if !loose.is_empty() {
            return err(format!("{id}: metric {} keeps the publisher's total rows (exclude_total_rows: false) but adds up {}", m.name, loose.join(", ")));
        }
    }
    Ok(())
}

fn check_covariate(entry: &CatalogEntry, sem: &SemanticModel) -> Result<(), RegistryError> {
    if !entry.research_areas.iter().any(|a| a == COVARIATE) {
        return Ok(());
    }
    let id = &entry.id;
    if entry.research_areas != [COVARIATE] || !entry.id_areas.is_empty() {
        return err(format!(
            "{id}: a covariate's only research area is covariate, with no id_areas"
        ));
    }
    if !entry.conditions.labels.is_empty() || !entry.gbd.causes.is_empty() {
        return err(format!(
            "{id}: a covariate lists no conditions and no GBD causes"
        ));
    }
    if !sem.series.is_empty() || !sem.generic_series.is_empty() {
        return err(format!("{id}: a covariate's semantic model has no series"));
    }
    Ok(())
}

fn check_hosts_agree(ds: &BTreeMap<String, Dataset>) -> Result<(), RegistryError> {
    let mut seen: HashMap<&str, (&str, bool)> = HashMap::new();
    for d in ds.values() {
        let s = &d.entry.source;
        let first = *seen
            .entry(&s.host)
            .or_insert((&d.entry.id, s.government_host));
        if first.1 != s.government_host {
            return err(format!(
                "{} and {} are both on {} but disagree on government_host",
                d.entry.id, first.0, s.host
            ));
        }
    }
    Ok(())
}

fn check_entities(ds: &BTreeMap<String, Dataset>) -> Result<(), RegistryError> {
    let mut owners: HashMap<&str, &str> = HashMap::new();
    for d in ds.values() {
        if let Some(own) = d.semantic.primary_entity() {
            if let Some(o) = owners.insert(&own.name, &d.entry.id) {
                return err(format!(
                    "{}: primary entity {} is already {o}'s; each key has one owner",
                    d.entry.id, own.name
                ));
            }
        }
    }
    for d in ds.values() {
        for ent in d
            .semantic
            .entities
            .iter()
            .filter(|e| e.type_ == EntityType::Foreign)
        {
            let owner = owners
                .get(ent.name.as_str())
                .and_then(|o| ds.get(*o))
                .filter(|o| o.entry.id != d.entry.id);
            let Some(owner) = owner else {
                return err(format!(
                    "{}: foreign entity {} names no other model's primary entity",
                    d.entry.id, ent.name
                ));
            };
            let types = |dset: &Dataset, cols: &[String]| -> Vec<String> {
                cols.iter()
                    .map(|c| {
                        dset.contract
                            .column(c)
                            .map(|c| c.physical_type.clone())
                            .unwrap_or_default()
                    })
                    .collect()
            };
            let theirs = owner
                .semantic
                .primary_entity()
                .map(|e| e.columns.clone())
                .unwrap_or_default();
            if types(d, &ent.columns) != types(owner, &theirs) {
                return err(format!(
                    "{}: foreign entity {} has other column types than {}'s",
                    d.entry.id, ent.name, owner.entry.id
                ));
            }
        }
    }
    Ok(())
}
