//! contracts/*.odcs.yaml (ODCS v3.2.0), parsed by hand as `registry.parse_contract` does: the document is read
//! as YAML, then each column's properties are checked one by one. Ported: the document shape, totalRows, every
//! per-column check of parse_contract's loop except valueBands, printedUnder, excerpt and labelCrosswalk's own
//! fields, plus the inlineCodes, periodThrough and duplicate-name checks. Not ported: conformedDimensions,
//! coverage, quality rules, dbt-expectations checks, rawLoad, unreliableRule's validation and caseDefinitions.

use std::collections::{BTreeMap, HashSet};

use serde_yaml::{Mapping, Value};

use crate::RegistryError;

pub const DUCKDB_TYPES: &[&str] = &[
    "VARCHAR",
    "BIGINT",
    "INTEGER",
    "DOUBLE",
    "DATE",
    "BOOLEAN",
    "TIMESTAMP",
];

fn logical_types(ptype: &str) -> &'static [&'static str] {
    match ptype {
        "VARCHAR" => &["string"],
        "BIGINT" | "INTEGER" => &["integer"],
        "DOUBLE" => &["number"],
        "DATE" => &["date"],
        "TIMESTAMP" => &["date", "timestamp"],
        "BOOLEAN" => &["boolean"],
        _ => &[],
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Dimension,
    Measure,
    Attribute,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub physical_type: String,
    pub logical_type: String,
    pub description: String,
    pub required: bool,
    pub role: Role,
    pub source_field: String,
    pub unit: Option<String>,
    pub missing_codes: Vec<String>,
    pub flag_for: Option<String>,
    pub flag_codes: Vec<(String, String)>,
    pub partial_places: Vec<(String, String)>,
    pub renamed_labels: Vec<(String, String)>,
    pub not_incidence: Vec<(String, String)>,
    pub not_incidence_label: Vec<(String, String)>,
    pub incidence_counterpart: Vec<(String, String)>,
    pub code_list: Vec<(String, String)>,
    /// labelCrosswalk: each link's earlier label and later labels (only the names the cross-check reads).
    pub label_links: Vec<(String, Vec<String>)>,
    pub no_cases_code: Option<String>,
    pub may_be_empty: bool,
    pub thousands_separator: Option<String>,
    pub inline_codes: bool,
    pub enum_values: Vec<String>,
    pub period_marks: Vec<(String, String)>,
    pub date_format: Option<String>,
    pub period_through: Option<String>,
    pub primary_key: bool,
}

#[derive(Debug, Clone)]
pub struct Contract {
    pub id: String,
    pub version: String,
    pub status: String,
    pub columns: Vec<Column>,
    pub total_rows: Option<String>,
    pub table_shape: String,
    /// Contract-level customProperties, by property name.
    pub custom: BTreeMap<String, Value>,
    /// unreliableRule: its kind and threshold (not validated here).
    pub unreliable_kind: String,
    pub unreliable_threshold: Option<f64>,
    pub open_questions: Vec<String>,
}

impl Contract {
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }
    pub fn column_names(&self) -> HashSet<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }
    pub fn flag_column(&self, column: &str) -> Option<&Column> {
        self.columns
            .iter()
            .find(|c| c.flag_for.as_deref() == Some(column))
    }
    pub fn primary_key(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect()
    }
}

/// Python's `str(x)` of a YAML scalar, for the places parse_contract stringifies.
pub fn py_str(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        other => serde_yaml::to_string(other)
            .unwrap_or_default()
            .trim()
            .to_string(),
    }
}

fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Number(n)) => n.as_f64() != Some(0.0),
        Some(Value::Sequence(s)) => !s.is_empty(),
        Some(Value::Mapping(m)) => !m.is_empty(),
        Some(Value::Tagged(_)) => true,
    }
}

fn get<'a>(m: &'a Mapping, k: &str) -> Option<&'a Value> {
    m.get(k).filter(|v| !v.is_null())
}

pub fn custom(props: Option<&Value>) -> Result<BTreeMap<String, Value>, RegistryError> {
    let mut out = BTreeMap::new();
    let Some(props) = props else { return Ok(out) };
    let items = match props {
        Value::Null => return Ok(out),
        Value::Sequence(s) => s,
        _ => return Err(RegistryError("customProperties must be a list".into())),
    };
    for item in items {
        match item
            .as_mapping()
            .and_then(|m| m.get("property").map(|p| (m, p)))
        {
            Some((m, p)) => {
                out.insert(py_str(p), m.get("value").cloned().unwrap_or(Value::Null));
            }
            None => {
                return Err(RegistryError(format!(
                    "customProperties entries need 'property' and 'value': {item:?}"
                )))
            }
        }
    }
    Ok(out)
}

fn pairs(v: Option<&Value>, wh: &str) -> Result<Vec<(String, String)>, RegistryError> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(vec![]);
    };
    let Some(m) = v.as_mapping() else {
        return Err(RegistryError(format!(
            "{wh} must map each label or code to a non-empty text"
        )));
    };
    let mut out = Vec::new();
    for (k, val) in m {
        let text = if val.is_null() {
            String::new()
        } else {
            py_str(val)
        };
        if text.trim().is_empty() || matches!(val, Value::Bool(false)) {
            return Err(RegistryError(format!(
                "{wh} must map each label or code to a non-empty text"
            )));
        }
        out.push((py_str(k), text));
    }
    Ok(out)
}

fn is_sql_ident(s: &str) -> bool {
    let mut b = s.bytes();
    matches!(b.next(), Some(c) if c.is_ascii_lowercase() || c == b'_')
        && b.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

fn unsafe_field(s: &str) -> bool {
    s.chars().any(|c| {
        matches!(c, '{' | '}' | '\\' | '\'' | '"' | '`') || (c as u32) < 0x20 || c as u32 == 0x7f
    })
}

fn date_format_ok(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if b.is_empty() {
        return false;
    }
    while i < b.len() {
        if b[i] == b'%' && i + 1 < b.len() && b"YmdHMS".contains(&b[i + 1]) {
            i += 2;
        } else if b"-/.: T".contains(&b[i]) {
            i += 1;
        } else {
            return false;
        }
    }
    s.contains("%Y")
}

fn label_links(v: Option<&Value>, wh: &str) -> Result<Vec<(String, Vec<String>)>, RegistryError> {
    let Some(Value::Sequence(items)) = v else {
        return match v {
            None | Some(Value::Null) => Ok(vec![]),
            _ => Err(RegistryError(format!("{wh} must be a list of links"))),
        };
    };
    let mut out = Vec::new();
    for it in items {
        let m = it
            .as_mapping()
            .ok_or_else(|| RegistryError(format!("{wh} must be a list of links")))?;
        let earlier = m
            .get("earlier")
            .map(py_str)
            .ok_or_else(|| RegistryError(format!("{wh}: a link names earlier")))?;
        let later = match m.get("later") {
            Some(Value::Sequence(s)) => s.iter().map(py_str).collect(),
            Some(v) if !v.is_null() => vec![py_str(v)],
            _ => return Err(RegistryError(format!("{wh}: a link names later"))),
        };
        out.push((earlier, later));
    }
    Ok(out)
}

pub fn parse_contract(doc: &Value, expected_id: &str) -> Result<Contract, RegistryError> {
    let err = |s: String| Err(RegistryError(s));
    let empty = Mapping::new();
    let d = doc.as_mapping().unwrap_or(&empty);
    if d.get("kind").and_then(Value::as_str) != Some("DataContract") {
        return err(format!("{expected_id}: contract kind must be DataContract"));
    }
    if !d
        .get("apiVersion")
        .map(py_str)
        .unwrap_or_default()
        .starts_with("v3.")
    {
        return err(format!(
            "{expected_id}: contract apiVersion must be ODCS v3.x"
        ));
    }
    let schema = match get(d, "schema") {
        Some(Value::Sequence(s)) => s.clone(),
        _ => vec![],
    };
    if schema.len() != 1 {
        return err(format!(
            "{expected_id}: contract must have exactly one schema object"
        ));
    }
    let obj = schema[0].as_mapping().cloned().unwrap_or_default();
    if obj.get("name").and_then(Value::as_str) != Some(expected_id) {
        return err(format!(
            "{expected_id}: schema object name must equal the dataset id"
        ));
    }
    let obj_custom = custom(obj.get("customProperties"))?;
    if obj_custom.contains_key("partialAreas") {
        return err(format!(
            "{expected_id}: declare places that cover only part of a place once, as partialPlaces on the place column, not as a schema-level partialAreas"
        ));
    }
    let Some(total) = obj_custom.get("totalRows").filter(|v| !v.is_null()) else {
        return err(format!(
            "{expected_id}: schema customProperties must declare totalRows (a predicate or 'none')"
        ));
    };
    let mut cols = Vec::new();
    let props = match get(&obj, "properties") {
        Some(Value::Sequence(s)) => s.clone(),
        _ => vec![],
    };
    for p in &props {
        let p = p.as_mapping().cloned().unwrap_or_default();
        let name = p.get("name").map(py_str).unwrap_or_default();
        if !is_sql_ident(&name) {
            return err(format!(
                "{expected_id}: column name {name:?} must be a lower-case SQL identifier"
            ));
        }
        let wh = format!("{expected_id}.{name}");
        let cp = custom(p.get("customProperties"))?;
        let role = match cp.get("role").and_then(Value::as_str) {
            Some("dimension") => Role::Dimension,
            Some("measure") => Role::Measure,
            Some("attribute") => Role::Attribute,
            _ => {
                return err(format!(
                    "{wh}: customProperties.role must be dimension, measure or attribute"
                ))
            }
        };
        let ptype = p
            .get("physicalType")
            .map(py_str)
            .unwrap_or_default()
            .to_uppercase();
        if !DUCKDB_TYPES.contains(&ptype.as_str()) {
            return err(format!(
                "{wh}: physicalType {ptype:?} is not a supported DuckDB type"
            ));
        }
        let logical = p.get("logicalType").map(py_str).unwrap_or_default();
        if !logical_types(&ptype).contains(&logical.as_str()) {
            return err(format!(
                "{wh}: logicalType {logical:?} does not match physicalType {ptype}"
            ));
        }
        let desc = get(&p, "description")
            .map(py_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        if desc.is_empty() {
            return err(format!(
                "{wh}: every column needs a description in clinical words"
            ));
        }
        let flag_for = cp.get("flagFor").filter(|v| !v.is_null()).map(py_str);
        let missing = match cp.get("missingCodes") {
            None | Some(Value::Null) => vec![],
            Some(Value::Sequence(s)) => s.iter().map(py_str).collect(),
            Some(v) if !truthy(Some(v)) => vec![],
            Some(_) => return err(format!("{wh}: missingCodes must be a list")),
        };
        if !missing.is_empty() && flag_for.is_some() {
            return err(format!(
                "{wh}: a flag column keeps its codes; it can't have missingCodes"
            ));
        }
        let source_field = cp
            .get("sourceField")
            .filter(|v| truthy(Some(v)))
            .map(py_str)
            .unwrap_or_else(|| name.clone());
        if unsafe_field(&source_field) {
            return err(format!(
                "{wh}: sourceField {source_field:?} has a brace, quote, backtick, backslash or control character"
            ));
        }
        let may_be_empty = match cp.get("mayBeEmpty") {
            None => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return err(format!("{wh}: mayBeEmpty must be true or false")),
        };
        let sep = cp.get("thousandsSeparator").filter(|v| !v.is_null());
        let sep = match sep {
            None => None,
            Some(Value::String(s))
                if ["BIGINT", "INTEGER", "DOUBLE"].contains(&ptype.as_str()) && [",", " ", "'"].contains(&s.as_str()) =>
            {
                Some(s.clone())
            }
            Some(_) => {
                return err(format!(
                    "{wh}: thousandsSeparator is one character (a comma, a space or an apostrophe) on a numeric column"
                ))
            }
        };
        let inline = match cp.get("inlineCodes") {
            None => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return err(format!("{wh}: inlineCodes is true or false")),
        };
        if inline && (flag_for.is_none() || ptype != "VARCHAR") {
            return err(format!("{wh}: inlineCodes is true or false, and true only on a VARCHAR flag column (flagFor)"));
        }
        let pr = |k: &str| pairs(cp.get(k), &format!("{wh}.{k}"));
        let flag_codes = pr("flagCodes")?;
        let partial_places = pr("partialPlaces")?;
        let renamed_labels = pr("renamedLabels")?;
        let not_incidence = pr("notIncidence")?;
        let not_incidence_label = pr("notIncidenceLabel")?;
        let incidence_counterpart = pr("incidenceCounterpart")?;
        let code_list = pr("codeList")?;
        let marks = pr("periodMarks")?;
        if !marks.is_empty()
            && (ptype != "VARCHAR"
                || role != Role::Dimension
                || marks.iter().any(|(m, _)| m.trim().is_empty()))
        {
            return err(format!(
                "{wh}: periodMarks belongs on a text (VARCHAR) dimension column"
            ));
        }
        let date_format = cp.get("dateFormat").filter(|v| !v.is_null());
        let date_format = match date_format {
            None => None,
            Some(Value::String(s))
                if ["DATE", "TIMESTAMP"].contains(&ptype.as_str()) && date_format_ok(s) =>
            {
                Some(s.clone())
            }
            Some(_) => {
                return err(format!(
                    "{wh}: dateFormat goes on a DATE or TIMESTAMP column and is a strptime format"
                ))
            }
        };
        let through = match cp.get("periodThrough").filter(|v| !v.is_null()) {
            None => None,
            Some(Value::String(s)) if role == Role::Dimension && marks.is_empty() => {
                Some(s.clone())
            }
            Some(_) => {
                return err(format!(
                    "{wh}: periodThrough belongs on a dimension column without periodMarks"
                ))
            }
        };
        let zero = cp.get("noCasesCode").filter(|v| !v.is_null()).map(py_str);
        if let Some(z) = &zero {
            if flag_for.is_none() || !flag_codes.iter().any(|(k, _)| k == z) {
                return err(format!(
                    "{wh}: noCasesCode must be one of this flag column's flagCodes"
                ));
            }
        }
        let enum_values = match get(&p, "enum") {
            None => vec![],
            Some(Value::Sequence(items)) => {
                let mut out = Vec::new();
                for v in items {
                    let scalar = |x: &Value| matches!(x, Value::String(_)) || x.as_i64().is_some();
                    match v {
                        Value::Mapping(m) if m.get("value").is_some_and(scalar) => {
                            out.push(py_str(&m["value"]))
                        }
                        x if scalar(x) => out.push(py_str(x)),
                        _ => {
                            return err(format!(
                                "{wh}: enum is a list of values, each {{value: ...}}"
                            ))
                        }
                    }
                }
                out
            }
            Some(_) => {
                return err(format!(
                    "{wh}: enum is a list of values, each {{value: ...}}"
                ))
            }
        };
        cols.push(Column {
            label_links: label_links(cp.get("labelCrosswalk"), &format!("{wh}.labelCrosswalk"))?,
            name,
            physical_type: ptype,
            logical_type: logical,
            description: desc,
            required: truthy(p.get("required")),
            role,
            source_field,
            unit: cp.get("unit").filter(|v| !v.is_null()).map(py_str),
            missing_codes: missing,
            flag_for,
            flag_codes,
            partial_places,
            renamed_labels,
            not_incidence,
            not_incidence_label,
            incidence_counterpart,
            code_list,
            no_cases_code: zero,
            may_be_empty,
            thousands_separator: sep,
            inline_codes: inline,
            enum_values,
            period_marks: marks,
            date_format,
            period_through: through,
            primary_key: p.get("primaryKey") == Some(&Value::Bool(true)),
        });
    }
    if cols.is_empty() {
        return err(format!("{expected_id}: contract declares no properties"));
    }
    check_inline_codes(expected_id, &cols)?;
    let dates: HashSet<&str> = cols
        .iter()
        .filter(|c| c.physical_type == "DATE")
        .map(|c| c.name.as_str())
        .collect();
    for c in &cols {
        if let Some(t) = &c.period_through {
            if !dates.contains(t.as_str()) {
                return err(format!("{expected_id}.{}: periodThrough names {t:?}, which is not a DATE column of this contract", c.name));
            }
        }
    }
    let mut seen = HashSet::new();
    if !cols.iter().all(|c| seen.insert(c.name.as_str())) {
        return err(format!("{expected_id}: duplicate column names in contract"));
    }
    let top = custom(d.get("customProperties"))?;
    if top.contains_key("conformedDimensions") {
        return err(format!(
            "{expected_id}: declare conformedDimensions on the schema object, not the contract"
        ));
    }
    let is_mart = obj_custom.contains_key("source") || obj_custom.contains_key("layer");
    if !is_mart {
        if let Some(k) = obj_custom
            .keys()
            .chain(top.keys())
            .find(|k| k.to_lowercase().starts_with("conformed") && *k != "conformedDimensions")
        {
            return err(format!(
                "{expected_id}: {k:?} is not a property; did you mean conformedDimensions?"
            ));
        }
    }
    let (unreliable_kind, unreliable_threshold) =
        match top.get("unreliableRule").and_then(Value::as_mapping) {
            Some(m) => (
                m.get("kind").map(py_str).unwrap_or_default(),
                m.get("threshold").and_then(Value::as_f64),
            ),
            None => ("none".to_string(), None),
        };
    let open_questions = match top.get("openQuestions") {
        Some(Value::Sequence(s)) => s
            .iter()
            .map(|q| match q {
                Value::Mapping(m) => m.get("question").map(py_str).unwrap_or_default(),
                other => py_str(other),
            })
            .collect(),
        _ => vec![],
    };
    let total_s = py_str(total).trim().to_string();
    Ok(Contract {
        id: expected_id.to_string(),
        version: d.get("version").map(py_str).unwrap_or_default(),
        status: d.get("status").map(py_str).unwrap_or_default(),
        columns: cols,
        total_rows: if total_s.eq_ignore_ascii_case("none") {
            None
        } else {
            Some(total_s)
        },
        table_shape: obj_custom.get("tableShape").map(py_str).unwrap_or_default(),
        custom: top,
        unreliable_kind,
        unreliable_threshold,
        open_questions,
    })
}

fn check_inline_codes(id: &str, cols: &[Column]) -> Result<(), RegistryError> {
    for c in cols {
        let number = c
            .flag_for
            .as_ref()
            .and_then(|f| cols.iter().find(|x| &x.name == f));
        let shares = number.is_some_and(|n| n.source_field == c.source_field);
        let numeric = number
            .is_some_and(|n| ["BIGINT", "INTEGER", "DOUBLE"].contains(&n.physical_type.as_str()));
        if c.inline_codes && !(shares && numeric) {
            return Err(RegistryError(format!(
                "{id}.{}: inlineCodes needs flagFor to name a numeric column that reads the same sourceField",
                c.name
            )));
        }
        if shares && numeric && !c.inline_codes {
            return Err(RegistryError(format!(
                "{id}.{}: it reads the same sourceField as {}, so the publisher writes codes in place of the number; declare inlineCodes: true",
                c.name,
                c.flag_for.as_deref().unwrap_or("")
            )));
        }
    }
    Ok(())
}
