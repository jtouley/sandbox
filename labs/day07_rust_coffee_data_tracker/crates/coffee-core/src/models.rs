//! Core data types shared by every stage (the original's `models.py`).
//!
//! Where the Python validates at run time (pydantic `Literal`s, `Field(ge=..)`, `model_post_init` checks), these
//! types make the invalid value unrepresentable: an enum for every closed set, a [`SafeId`] that can only be built
//! from a checked string, and an [`EquipmentKind`] that carries a grinder's scale only on a grinder.

use crate::{py, text};
use chrono::{DateTime, NaiveDate, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::fmt;
use std::sync::LazyLock;

/// The storefront platforms a connector exists for. Anything else probes as `Generic`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    Shopify,
    Woocommerce,
    Squarespace,
    SquareOnline,
    Generic,
}

impl Platform {
    pub fn as_str(self) -> &'static str {
        match self {
            Platform::Shopify => "shopify",
            Platform::Woocommerce => "woocommerce",
            Platform::Squarespace => "squarespace",
            Platform::SquareOnline => "square_online",
            Platform::Generic => "generic",
        }
    }
}

impl fmt::Display for Platform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The connector that crawls a store on this platform (a probe's answer, which may end in "?" when unsure).
pub fn adapter_of(platform: &str) -> Platform {
    match platform {
        "shopify" => Platform::Shopify,
        "woocommerce" => Platform::Woocommerce,
        _ => match platform.trim_end_matches('?') {
            "squarespace" => Platform::Squarespace,
            "square_online" => Platform::SquareOnline,
            _ => Platform::Generic,
        },
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Roaster {
    pub roaster_id: String,
    pub name: String,
    pub host: String,
    #[serde(default)]
    pub platform: String,
    #[serde(default)]
    pub city: String,
    #[serde(default)]
    pub state: String,
}

impl Roaster {
    pub fn adapter(&self) -> Platform {
        adapter_of(&self.platform)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Variant {
    pub variant_id: String,
    #[serde(default)]
    pub title: String,
    /// The price as the store states it, in `currency` (never converted).
    pub price_usd: Option<f64>,
    pub currency: Option<String>,
    pub grams: Option<i32>,
    pub available: Option<bool>,
}

/// A store's stated currency, kept as given: None only when missing, empty or not a string.
pub fn currency_code(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::String(s)) if !py::strip(s).is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// One product as a store lists it, before any judgement about it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatalogItem {
    pub roaster_id: String,
    pub product_id: String,
    pub handle: String,
    pub url: String,
    pub title: String,
    pub platform: Platform,
    #[serde(default)]
    pub vendor: String,
    #[serde(default)]
    pub product_type: String,
    #[serde(default)]
    pub tags: Vec<String>,
    pub image: Option<String>,
    #[serde(default)]
    pub variants: Vec<Variant>,
    #[serde(default)]
    pub body_hash: String,
    pub published_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub payload_hash: String,
    /// Used for classification and enrichment, never written to the snapshot.
    #[serde(default, skip_serializing)]
    pub body_text: String,
}

static TITLE_TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<[^>]{0,40}>").expect("pattern"));

/// Some feeds escape titles twice ("Tried &amp;amp; True") or leave markup in them: unescape until nothing changes
/// (at most three times), then drop tags and extra spaces.
pub fn clean_title(v: &str) -> String {
    let mut v = v.to_string();
    for _ in 0..3 {
        let u = text::unescape(&v);
        if u == v {
            break;
        }
        v = u;
    }
    py::squash(&TITLE_TAG.replace_all(&v, " "))
}

impl CatalogItem {
    /// Apply the model's own normalisation (pydantic's validators): the title cleaned, the body hashed.
    pub fn normalized(mut self) -> Self {
        self.title = clean_title(&self.title);
        if !self.body_text.is_empty() && self.body_hash.is_empty() {
            self.body_hash = hex::encode(Sha1::digest(self.body_text.as_bytes()))[..16].to_string();
        }
        self
    }

    /// Stable across runs and renames: the roaster's domain plus the store's own product id.
    pub fn coffee_id(&self) -> String {
        format!("{}:{}", self.roaster_id, self.product_id)
    }
}

/// Canonical JSON of a raw payload (sorted keys, no spaces, Python's float repr), as `json.dumps(..., sort_keys=
/// True, separators=(",", ":"), ensure_ascii=False)` writes it.
pub fn canonical_json(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                out.push_str(&n.to_string());
            } else {
                out.push_str(&py::float_repr(n.as_f64().unwrap_or(f64::NAN)));
            }
        }
        Value::String(s) => out.push_str(&serde_json::to_string(s).expect("string")),
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_json(x, out);
            }
            out.push(']');
        }
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).expect("key"));
                out.push(':');
                canonical_json(&m[k], out);
            }
            out.push('}');
        }
    }
}

/// A stable hash of a raw store payload: key order never changes it.
pub fn payload_hash(payload: &Value) -> String {
    let mut s = String::new();
    canonical_json(payload, &mut s);
    hex::encode(Sha256::digest(s.as_bytes()))[..32].to_string()
}

/// How a coffee was processed. A closed set: the LLM's free text is mapped onto it, never stored as is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Process {
    Washed,
    Natural,
    Honey,
    Anaerobic,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoastLevel {
    Light,
    Medium,
    Dark,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Method {
    #[default]
    Rules,
    Llm,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Enrichment {
    pub origin_country: Option<String>,
    pub origin_region: Option<String>,
    pub producer: Option<String>,
    pub process: Option<Process>,
    pub varietals: Vec<String>,
    pub elevation_masl_min: Option<i32>,
    pub elevation_masl_max: Option<i32>,
    pub roast_level: Option<RoastLevel>,
    pub tasting_notes: Vec<String>,
    pub is_blend: Option<bool>,
    pub is_decaf: Option<bool>,
    pub method: Method,
    pub body_hash: String,
}

/// An id that is safe in a lake file name: 1-64 letters, digits, '-' or '_', starting with a letter or digit.
/// The only way to get one is [`SafeId::new`] (or deserializing, which calls it), so "../../x" can never reach a
/// path.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SafeId(String);

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ModelError {
    #[error("ids must be 1-64 letters, digits, '-' or '_'")]
    BadId,
    #[error("{0} must be from {1} to {2}")]
    OutOfRange(&'static str, f64, f64),
    #[error("scale_min must be below scale_max")]
    BadScale,
    #[error("scale_step must be above 0")]
    BadStep,
}

impl SafeId {
    pub fn new(v: &str) -> Result<Self, ModelError> {
        let b = v.as_bytes();
        let ok = (1..=64).contains(&b.len())
            && b[0].is_ascii_alphanumeric()
            && b.iter().all(|c| c.is_ascii_alphanumeric() || *c == b'-' || *c == b'_');
        ok.then(|| SafeId(v.to_string())).ok_or(ModelError::BadId)
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for SafeId {
    type Error = ModelError;
    fn try_from(v: String) -> Result<Self, Self::Error> {
        SafeId::new(&v)
    }
}

impl From<SafeId> for String {
    fn from(v: SafeId) -> String {
        v.0
    }
}

/// A float that was checked against a closed range when it was made.
fn bounded(name: &'static str, v: f64, lo: f64, hi: f64) -> Result<f64, ModelError> {
    if (lo..=hi).contains(&v) {
        Ok(v)
    } else {
        Err(ModelError::OutOfRange(name, lo, hi))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Taste {
    Sour,
    Balanced,
    Bitter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShotSource {
    App,
    Mcp,
    Issue,
}

/// One logged shot. Built only through [`Shot::new`] (or its checked deserializer), so its numbers are in range.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "RawShot")]
pub struct Shot {
    pub shot_id: SafeId,
    pub brewed_at: DateTime<Utc>,
    pub coffee_id: Option<String>,
    pub roast_date: Option<NaiveDate>,
    pub grinder_setting: f64,
    pub dose_g: f64,
    pub yield_g: f64,
    pub time_s: f64,
    pub water_temp_c: Option<f64>,
    pub rating: u8,
    pub taste: Option<Taste>,
    pub source: Option<ShotSource>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawShot {
    shot_id: SafeId,
    brewed_at: DateTime<Utc>,
    coffee_id: Option<String>,
    roast_date: Option<NaiveDate>,
    grinder_setting: f64,
    dose_g: f64,
    yield_g: f64,
    time_s: f64,
    water_temp_c: Option<f64>,
    rating: u8,
    taste: Option<Taste>,
    source: Option<ShotSource>,
}

impl TryFrom<RawShot> for Shot {
    type Error = ModelError;
    fn try_from(r: RawShot) -> Result<Self, Self::Error> {
        Ok(Shot {
            grinder_setting: bounded("grinder_setting", r.grinder_setting, -1000.0, 10000.0)?,
            dose_g: bounded("dose_g", r.dose_g, 5.0, 30.0)?,
            yield_g: bounded("yield_g", r.yield_g, 5.0, 500.0)?,
            time_s: bounded("time_s", r.time_s, 1.0, 600.0)?,
            water_temp_c: r.water_temp_c.map(|t| bounded("water_temp_c", t, 70.0, 100.0)).transpose()?,
            rating: bounded("rating", f64::from(r.rating), 1.0, 5.0)? as u8,
            shot_id: r.shot_id,
            brewed_at: r.brewed_at,
            coffee_id: r.coffee_id,
            roast_date: r.roast_date,
            taste: r.taste,
            source: r.source,
        })
    }
}

/// A grinder, machine or basket. The Python checks "a grinder needs scale_min, scale_max and scale_step" at run
/// time; here a grinder without a scale, or a basket without a dose, is a value that can't be written down.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EquipmentKind {
    Grinder { scale: GrinderScale },
    Machine,
    Basket { basket_dose_g: f64 },
}

/// A grinder's dial: min below max and a positive step, checked once when it is made.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "(f64, f64, f64, bool)", into = "(f64, f64, f64, bool)")]
pub struct GrinderScale {
    min: f64,
    max: f64,
    step: f64,
    finer_is_lower: bool,
}

impl GrinderScale {
    pub fn new(min: f64, max: f64, step: f64, finer_is_lower: bool) -> Result<Self, ModelError> {
        if step <= 0.0 {
            return Err(ModelError::BadStep);
        }
        if min >= max {
            return Err(ModelError::BadScale);
        }
        Ok(Self { min, max, step, finer_is_lower })
    }
    pub fn range(&self) -> (f64, f64, f64) {
        (self.min, self.max, self.step)
    }
    pub fn finer_is_lower(&self) -> bool {
        self.finer_is_lower
    }
}

impl TryFrom<(f64, f64, f64, bool)> for GrinderScale {
    type Error = ModelError;
    fn try_from(v: (f64, f64, f64, bool)) -> Result<Self, Self::Error> {
        GrinderScale::new(v.0, v.1, v.2, v.3)
    }
}

impl From<GrinderScale> for (f64, f64, f64, bool) {
    fn from(s: GrinderScale) -> Self {
        (s.min, s.max, s.step, s.finer_is_lower)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Equipment {
    pub equipment_id: SafeId,
    pub name: String,
    #[serde(flatten)]
    pub kind: EquipmentKind,
    #[serde(default)]
    pub retired: bool,
}

// Patterns of models.parse_grams, in the order they are tried.
static GRAMS: LazyLock<[(Regex, f64); 4]> = LazyLock::new(|| {
    [
        (Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(?:kg|kilo)").expect("kg"), 1000.0),
        (Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(?:lb|lbs|pound|#)").expect("lb"), 453.592),
        (Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(?:oz|ounce)").expect("oz"), 28.3495),
        (Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(?:g|gr|gram)s?\b").expect("g"), 1.0),
    ]
});

/// '12 oz' -> 340, '2 lb' -> 907, '250g' -> 250. None when no weight is present or it is outside 30 g - 25 kg.
pub fn parse_grams(text: &str) -> Option<i32> {
    for (pat, factor) in GRAMS.iter() {
        if let Some(c) = pat.captures(text) {
            let v: f64 = parse_number(&c[1])?;
            let grams = py::round(v * factor);
            return (30..=25_000).contains(&grams).then_some(grams as i32);
        }
    }
    None
}

/// `float(s)` for a matched run of digits (Unicode digits too, as Python reads them).
pub fn parse_number(s: &str) -> Option<f64> {
    if let Ok(v) = s.parse() {
        return Some(v);
    }
    let ascii: String = s
        .chars()
        .map(|c| if c == '.' { Some('.') } else { c.to_digit(10).map(|d| char::from(b'0' + d as u8)) })
        .collect::<Option<String>>()?;
    ascii.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn grams() {
        assert_eq!(parse_grams("12 oz"), Some(340));
        assert_eq!(parse_grams("2 lb"), Some(907));
        assert_eq!(parse_grams("250g"), Some(250));
        assert_eq!(parse_grams("Whole Bean"), None);
        assert_eq!(parse_grams("100 lb"), None);
    }

    #[test]
    fn adapters() {
        assert_eq!(adapter_of("shopify"), Platform::Shopify);
        assert_eq!(adapter_of("squarespace?"), Platform::Squarespace);
        assert_eq!(adapter_of("shopify?"), Platform::Generic);
        assert_eq!(adapter_of("wix?"), Platform::Generic);
    }

    #[test]
    fn titles_are_cleaned() {
        assert_eq!(clean_title("Tried &amp;amp; True"), "Tried & True");
        assert_eq!(clean_title("3 Month Gift<br>"), "3 Month Gift");
    }

    #[test]
    fn payload_hash_ignores_key_order() {
        let a = json!({"b": 1, "a": [1.0, "x"]});
        let b = json!({"a": [1.0, "x"], "b": 1});
        assert_eq!(payload_hash(&a), payload_hash(&b));
        let mut s = String::new();
        canonical_json(&a, &mut s);
        assert_eq!(s, r#"{"a":[1.0,"x"],"b":1}"#);
    }

    #[test]
    fn invalid_states_are_refused() {
        assert!(SafeId::new("../../x").is_err());
        assert!(SafeId::new("shot-1").is_ok());
        assert!(GrinderScale::new(10.0, 1.0, 1.0, true).is_err());
        let bad: Result<Shot, _> = serde_json::from_value(json!({
            "shot_id": "s1", "brewed_at": "2026-12-01T08:00:00Z", "coffee_id": null, "roast_date": null,
            "grinder_setting": 12.0, "dose_g": 50.0, "yield_g": 36.0, "time_s": 28.0, "water_temp_c": null,
            "rating": 4, "taste": null, "source": null
        }));
        assert!(bad.is_err(), "a 50 g dose is out of range");
        let grinder: Equipment = serde_json::from_value(json!({
            "equipment_id": "g1", "name": "Niche", "kind": "grinder", "scale": [0.0, 50.0, 1.0, true]
        }))
        .expect("grinder");
        assert!(matches!(grinder.kind, EquipmentKind::Grinder { .. }));
        let no_scale: Result<Equipment, _> =
            serde_json::from_value(json!({"equipment_id": "g2", "name": "X", "kind": "grinder"}));
        assert!(no_scale.is_err(), "a grinder without a scale doesn't deserialize");
    }
}
