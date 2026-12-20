//! Rule settings: the code defines the rule types, the admin's settings configure them (the original's `rules.py`).
//!
//! The Python validates a JSON document by hand and returns a normalised `dict`. Here [`check`] does the same
//! validation (every problem, one per line, in the original's wording) but returns a typed [`Settings`], so code
//! downstream can't read a polarity that isn't one of the three, or a parameter of the wrong type.

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub const SCHEMA_VERSION: i64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Polarity {
    Supports,
    Doubts,
    Restore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Family {
    Classifier,
    Catalog,
    Listing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Proposal {
    Exclude,
    Include,
}

const POLARITIES: &[&str] = &["supports", "doubts", "restore"];
const FAMILIES: &[&str] = &["classifier", "catalog", "listing"];
const PROPOSALS: &[&str] = &["exclude", "include"];
static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9 &-]{0,59}$").expect("pattern"));

/// A parameter's type and bounds: an int within `lo..=hi`, or a list of `lo..=hi` names.
#[derive(Debug, Clone)]
pub enum Param {
    Int { default: i64, lo: i64, hi: i64 },
    Names { default: &'static [&'static str], lo: usize, hi: usize },
}

#[derive(Debug, Clone)]
pub struct RuleType {
    pub id: &'static str,
    pub family: Family,
    /// direction -> default polarity; "" for a rule with one direction.
    pub polarity: &'static [(&'static str, Polarity)],
    pub params: &'static [(&'static str, Param)],
    pub proposes: Option<Proposal>,
}

pub static RULE_TYPES: LazyLock<Vec<RuleType>> = LazyLock::new(|| {
    vec![
        RuleType {
            id: "verdict_flip",
            family: Family::Classifier,
            polarity: &[("added", Polarity::Supports), ("removed", Polarity::Restore)],
            params: &[],
            proposes: None,
        },
        RuleType {
            id: "shared_body",
            family: Family::Catalog,
            polarity: &[("", Polarity::Doubts)],
            params: &[
                ("min_products", Param::Int { default: 3, lo: 2, hi: 1000 }),
                ("min_chars", Param::Int { default: 60, lo: 10, hi: 2000 }),
            ],
            proposes: None,
        },
        RuleType {
            id: "non_coffee_type",
            family: Family::Listing,
            polarity: &[("", Polarity::Supports)],
            params: &[("types", Param::Names { default: &["drink mix", "nuts", "books", "parts"], lo: 1, hi: 50 })],
            proposes: Some(Proposal::Exclude),
        },
    ]
});

/// A parameter's checked value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ParamValue {
    Int(i64),
    Names(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleSetting {
    pub id: String,
    pub family: Family,
    /// direction -> polarity ("" for a rule with one direction).
    pub polarity: BTreeMap<String, Polarity>,
    pub params: BTreeMap<String, ParamValue>,
    pub proposes: Option<Proposal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removal {
    pub supports_min: u8,
    pub distinct_families: bool,
    pub coverage_blocks: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settings {
    pub rules: Vec<RuleSetting>,
    pub removal: Removal,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}", .0.join("; "))]
pub struct SettingsError(pub Vec<String>);

/// The defaults as a document, as `rules.DEFAULTS`.
pub fn defaults() -> Value {
    let rules: Vec<Value> = RULE_TYPES
        .iter()
        .map(|t| {
            let mut r = Map::new();
            r.insert("id".into(), json!(t.id));
            r.insert("family".into(), serde_json::to_value(t.family).expect("family"));
            r.insert("polarity".into(), polarity_doc(t));
            if !t.params.is_empty() {
                let params: Map<String, Value> = t
                    .params
                    .iter()
                    .map(|(k, p)| {
                        let v = match p {
                            Param::Int { default, .. } => json!(default),
                            Param::Names { default, .. } => json!(default),
                        };
                        ((*k).to_string(), v)
                    })
                    .collect();
                r.insert("params".into(), Value::Object(params));
            }
            if let Some(p) = t.proposes {
                r.insert("proposes".into(), serde_json::to_value(p).expect("proposal"));
            }
            Value::Object(r)
        })
        .collect();
    json!({
        "schema": SCHEMA_VERSION,
        "rules": rules,
        "readiness": {"removal": {"supports_min": 2, "distinct_families": true, "live_check": "required",
                                  "blocked_by": ["doubts", "coverage"]}},
    })
}

fn polarity_doc(t: &RuleType) -> Value {
    if t.polarity.len() == 1 && t.polarity[0].0.is_empty() {
        serde_json::to_value(t.polarity[0].1).expect("polarity")
    } else {
        Value::Object(t.polarity.iter().map(|(d, p)| ((*d).to_string(), serde_json::to_value(p).expect("p"))).collect())
    }
}

fn parse<T: for<'de> Deserialize<'de>>(v: Option<&Value>) -> Option<T> {
    v.and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// Settings the deployed code can read, or every problem. `strict`: an edit (unknown keys are errors); otherwise a
/// saved document (unknown keys are left out). A rule type the document doesn't list gets its defaults.
pub fn check(doc: &Value, strict: bool) -> Result<Settings, SettingsError> {
    let mut p: Vec<String> = Vec::new();
    let Some(doc) = doc.as_object() else {
        return Err(SettingsError(vec!["settings must be an object".into()]));
    };
    if doc.get("schema").and_then(Value::as_i64) != Some(SCHEMA_VERSION) {
        p.push(format!("schema must be {SCHEMA_VERSION}"));
    }
    let mut extra: Vec<&String> =
        doc.keys().filter(|k| !["schema", "rules", "readiness"].contains(&k.as_str())).collect();
    extra.sort();
    if !extra.is_empty() && strict {
        p.push(format!("unknown keys: {}", extra.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")));
    }
    let empty = Vec::new();
    let rules = match doc.get("rules") {
        Some(Value::Array(a)) => a,
        _ => {
            p.push("rules must be a list".into());
            &empty
        }
    };
    let ids: Vec<&str> = RULE_TYPES.iter().map(|t| t.id).collect();
    let mut out: Vec<RuleSetting> = Vec::new();
    for (i, r) in rules.iter().enumerate() {
        let t = r.get("id").and_then(Value::as_str).and_then(|id| RULE_TYPES.iter().find(|t| t.id == id));
        let (Some(obj), Some(t)) = (r.as_object(), t) else {
            if strict || !r.is_object() {
                p.push(format!("rules[{i}]: id must be one of {}", ids.join(", ")));
            }
            continue;
        };
        let at = t.id;
        if out.iter().any(|o| o.id == at) {
            p.push(format!("{at}: listed twice"));
        }
        let mut unknown: Vec<&String> =
            obj.keys().filter(|k| !["id", "family", "polarity", "params", "proposes"].contains(&k.as_str())).collect();
        unknown.sort();
        if !unknown.is_empty() && strict {
            p.push(format!("{at}: unknown keys {}", unknown.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")));
        }
        let family: Option<Family> = parse(obj.get("family"));
        if family.is_none() {
            p.push(format!("{at}: family must be one of {}", FAMILIES.join(", ")));
        }
        let dirs: Vec<&str> = t.polarity.iter().map(|(d, _)| *d).collect();
        let mut polarity = BTreeMap::new();
        if dirs == [""] {
            match parse::<Polarity>(obj.get("polarity")) {
                Some(pol) => {
                    polarity.insert(String::new(), pol);
                }
                None => p.push(format!("{at}: polarity is required: one of {}", POLARITIES.join(", "))),
            }
        } else {
            let given: Option<BTreeMap<String, Polarity>> = parse(obj.get("polarity"));
            match given {
                Some(m) if m.len() == dirs.len() && dirs.iter().all(|d| m.contains_key(*d)) => polarity = m,
                _ => p.push(format!(
                    "{at}: polarity is required for each of {}: one of {}",
                    dirs.join(", "),
                    POLARITIES.join(", ")
                )),
            }
        }
        let names: Vec<&str> = t.params.iter().map(|(k, _)| *k).collect();
        let given = match obj.get("params") {
            None | Some(Value::Null) => Map::new(),
            Some(Value::Object(m)) if !(strict && m.keys().any(|k| !names.contains(&k.as_str()))) => m.clone(),
            Some(_) => {
                p.push(format!(
                    "{at}: params may only be {}",
                    if names.is_empty() { "none".to_string() } else { names.join(", ") }
                ));
                Map::new()
            }
        };
        let mut params = BTreeMap::new();
        for (k, spec) in t.params {
            let v = given.get(*k);
            match spec {
                Param::Int { default, lo, hi } => {
                    let n = match v {
                        None => Some(*default),
                        Some(Value::Number(n)) => n.as_i64(),
                        _ => None,
                    };
                    match n.filter(|n| (lo..=hi).contains(&n)) {
                        Some(n) => {
                            params.insert((*k).to_string(), ParamValue::Int(n));
                        }
                        None => p.push(format!("{at}: {k} must be a whole number from {lo} to {hi}")),
                    }
                }
                Param::Names { default, lo, hi } => {
                    let list: Option<Vec<String>> = match v {
                        None => Some(default.iter().map(|s| s.to_string()).collect()),
                        Some(v) => parse(Some(v)),
                    };
                    let list = list.map(|l| l.iter().map(|x| x.trim().to_lowercase()).collect::<Vec<_>>());
                    match list.filter(|l| (lo..=hi).contains(&&l.len()) && l.iter().all(|x| NAME.is_match(x))) {
                        Some(l) => {
                            params.insert((*k).to_string(), ParamValue::Names(l));
                        }
                        None => p.push(format!(
                            "{at}: {k} must be a list of {lo} to {hi} names (letters, digits, spaces, & and -)"
                        )),
                    }
                }
            }
        }
        let proposes = match obj.get("proposes") {
            None => t.proposes,
            Some(v) => {
                let parsed: Option<Proposal> = parse(Some(v));
                if parsed.is_none() && !v.is_null() {
                    p.push(format!("{at}: proposes must be one of {}", PROPOSALS.join(", ")));
                }
                parsed
            }
        };
        if let Some(family) = family {
            out.push(RuleSetting { id: at.to_string(), family, polarity, params, proposes });
        }
    }
    for t in RULE_TYPES.iter() {
        if !out.iter().any(|o| o.id == t.id) && !rules.iter().any(|r| r.get("id").and_then(Value::as_str) == Some(t.id))
        {
            out.push(default_rule(t));
        }
    }
    out.sort_by_key(|r| ids.iter().position(|id| *id == r.id));
    let ready = doc.get("readiness").and_then(|r| r.get("removal")).and_then(Value::as_object);
    if ready.is_none() {
        p.push("readiness.removal is required".into());
    }
    let ready = ready.cloned().unwrap_or_default();
    let supports_min =
        ready.get("supports_min").and_then(Value::as_i64).filter(|n| (1..=FAMILIES.len() as i64).contains(n));
    if supports_min.is_none() {
        p.push(format!("readiness.removal.supports_min must be 1 to {}", FAMILIES.len()));
    }
    let distinct = ready.get("distinct_families").and_then(Value::as_bool);
    if distinct.is_none() {
        p.push("readiness.removal.distinct_families must be true or false".into());
    }
    if ready.get("live_check").and_then(Value::as_str) != Some("required") {
        p.push("readiness.removal.live_check must be 'required'".into());
    }
    let blocked: Option<Vec<String>> = parse(ready.get("blocked_by"));
    let blocked_ok = blocked
        .as_ref()
        .is_some_and(|b| b.iter().all(|x| x == "doubts" || x == "coverage") && b.iter().any(|x| x == "doubts"));
    if !blocked_ok {
        p.push("readiness.removal.blocked_by must include doubts, and may include coverage".into());
    }
    if !p.is_empty() {
        return Err(SettingsError(p));
    }
    Ok(Settings {
        rules: out,
        removal: Removal {
            supports_min: supports_min.unwrap_or(2) as u8,
            distinct_families: distinct.unwrap_or(true),
            coverage_blocks: blocked.is_some_and(|b| b.iter().any(|x| x == "coverage")),
        },
    })
}

fn default_rule(t: &RuleType) -> RuleSetting {
    RuleSetting {
        id: t.id.to_string(),
        family: t.family,
        polarity: t.polarity.iter().map(|(d, p)| ((*d).to_string(), *p)).collect(),
        params: t
            .params
            .iter()
            .map(|(k, p)| {
                let v = match p {
                    Param::Int { default, .. } => ParamValue::Int(*default),
                    Param::Names { default, .. } => ParamValue::Names(default.iter().map(|s| s.to_string()).collect()),
                };
                ((*k).to_string(), v)
            })
            .collect(),
        proposes: t.proposes,
    }
}

/// What an edit changes in *how* rules decide: a rule's family, polarity or proposal, or readiness.
pub fn decides(old: &Settings, new: &Settings) -> Vec<String> {
    let mut out = Vec::new();
    for t in RULE_TYPES.iter() {
        let (a, b) = (old.rules.iter().find(|r| r.id == t.id), new.rules.iter().find(|r| r.id == t.id));
        if a.map(|r| r.family) != b.map(|r| r.family) {
            out.push(format!("{}.family", t.id));
        }
        if a.map(|r| &r.polarity) != b.map(|r| &r.polarity) {
            out.push(format!("{}.polarity", t.id));
        }
        if a.map(|r| r.proposes) != b.map(|r| r.proposes) {
            out.push(format!("{}.proposes", t.id));
        }
    }
    out.sort();
    if old.removal != new.removal {
        out.push("readiness".into());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_check() {
        let s = check(&defaults(), true).expect("defaults are valid");
        assert_eq!(s.rules.len(), 3);
        assert_eq!(s.removal.supports_min, 2);
    }

    #[test]
    fn every_problem_is_reported() {
        let mut d = defaults();
        d["rules"][1]["polarity"] = json!("maybe");
        d["rules"][1]["params"]["min_products"] = json!(1);
        d["readiness"]["removal"]["live_check"] = json!("optional");
        d["extra"] = json!(1);
        let e = check(&d, true).expect_err("invalid");
        assert_eq!(e.0.len(), 4, "{e}");
        assert!(check(&d, false).is_err(), "a bad polarity is an error even when reading");
    }

    #[test]
    fn missing_rule_gets_defaults_and_decides_reports_changes() {
        let mut d = defaults();
        d["rules"].as_array_mut().expect("rules").remove(2);
        let s = check(&d, true).expect("valid");
        assert_eq!(s.rules[2].id, "non_coffee_type");
        let mut e = defaults();
        e["rules"][0]["polarity"]["added"] = json!("doubts");
        let changed = check(&e, true).expect("valid");
        assert_eq!(decides(&s, &changed), vec!["verdict_flip.polarity"]);
    }
}
