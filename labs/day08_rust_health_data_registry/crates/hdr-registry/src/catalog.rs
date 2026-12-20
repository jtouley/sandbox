//! catalog/*.yaml: one reviewed entry per dataset. Every struct refuses unknown keys, as the Python's pydantic
//! `Strict` base does (`extra="forbid"`). The per-type adapter config blocks (socrata, odata, https_file,
//! html_table, pdf_table, dashboard_export) and extension uses are kept as YAML values: their own strict schemas
//! live in source_config.py and are not ported here (see the README).

use serde::Deserialize;
use serde_yaml::Value;

use crate::RegistryError;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Years {
    pub start: i64,
    #[serde(default)]
    pub end: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attribution {
    pub authors: String,
    pub title: String,
    pub journal: String,
    pub doi_url: String,
    pub licence: String,
}

pub const ATTRIBUTION_LICENCES: &[&str] = &["cc-by", "cc0"];
pub const REDISTRIBUTABLE_LICENCES: &[&str] = &["public-domain-us-federal", "cc-by", "cc0"];

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Licence {
    pub id: String,
    pub redistribution: bool,
    pub terms_url: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub attribution: Option<Attribution>,
}

impl Licence {
    pub fn plain_name(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.id)
    }
    fn check(&self) -> Result<(), String> {
        if self.redistribution && !REDISTRIBUTABLE_LICENCES.contains(&self.id.as_str()) {
            return Err(format!(
                "licence {} is not on the reviewed list of licences that allow a public copy; set redistribution: false",
                self.id
            ));
        }
        if self.redistribution
            && ATTRIBUTION_LICENCES.contains(&self.id.as_str())
            && self.attribution.is_none()
        {
            return Err(format!(
                "licence {} allows a public copy only with attribution on every record",
                self.id
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WideToLong {
    pub keep: Vec<String>,
    pub stubs: Vec<String>,
    pub key_field: String,
    #[serde(default = "default_key_pattern")]
    pub key_pattern: String,
    #[serde(default)]
    pub expected_keys: Vec<String>,
}
fn default_key_pattern() -> String {
    r"\d{4}".into()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reshape {
    pub wide_to_long: WideToLong,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Granularity {
    Abstract,
    Congress,
}
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TextPolicy {
    ByLicence,
    LinkOnly,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Supplement {
    pub year: i64,
    pub issn: String,
    pub volume: String,
    #[serde(default)]
    pub issue: Option<String>,
    #[serde(default)]
    pub page_prefix: Option<String>,
    #[serde(default)]
    pub doi_prefix: Option<String>,
    #[serde(default)]
    pub doi_pattern: Option<String>,
    #[serde(default)]
    pub exclude_dois: Vec<String>,
    pub from_pub_date: String,
    pub until_pub_date: String,
    pub evidence: String,
    #[serde(default)]
    pub granularity: Option<Granularity>,
    #[serde(default)]
    pub text_policy: Option<TextPolicy>,
    #[serde(default)]
    pub verified: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableauView {
    pub view: String,
    pub worksheets: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub suppressed_by: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tableau {
    pub views: Vec<TableauView>,
}

pub const TYPE_NAMES: &[&str] = &[
    "socrata",
    "odata",
    "https_csv",
    "https_file",
    "html_table",
    "pdf_table",
    "tableau",
    "doi",
    "dashboard_export",
];
pub const TYPE_BLOCKS: &[&str] = &[
    "socrata",
    "odata",
    "https_file",
    "html_table",
    "pdf_table",
    "dashboard_export",
];
const BLOCK_REQUIRED: &[&str] = &["https_file", "html_table", "pdf_table", "dashboard_export"];

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    #[serde(default)]
    pub portal: Option<String>,
    #[serde(default, rename = "type")]
    pub type_: Option<String>,
    pub host: String,
    pub dataset: String,
    pub landing_url: String,
    pub api_url: String,
    #[serde(default)]
    pub encoding: Option<String>,
    #[serde(default)]
    pub reshape: Option<Reshape>,
    #[serde(default)]
    pub tableau: Option<Tableau>,
    #[serde(default)]
    pub government_host: bool,
    #[serde(default)]
    pub browser: bool,
    #[serde(default)]
    pub supplements: Vec<Supplement>,
    #[serde(default)]
    pub enrich_hosts: Vec<String>,
    #[serde(default)]
    pub conference: Option<String>,
    #[serde(default)]
    pub conference_name: Option<String>,
    #[serde(default)]
    pub socrata: Option<Value>,
    #[serde(default)]
    pub odata: Option<Value>,
    #[serde(default)]
    pub https_file: Option<Value>,
    #[serde(default)]
    pub html_table: Option<Value>,
    #[serde(default)]
    pub pdf_table: Option<Value>,
    #[serde(default)]
    pub dashboard_export: Option<Value>,
    #[serde(default)]
    pub extensions: Vec<Value>,
    #[serde(default)]
    pub min_interval_s: Option<f64>,
    #[serde(default)]
    pub read_timeout_s: Option<f64>,
    #[serde(default)]
    pub scope_paths: Vec<String>,
}

pub const GOVERNMENT_HOST_SUFFIXES: &[&str] = &[".gov", ".mil", ".mi.us", ".state.us"];
pub const GOVERNMENT_DOMAINS: &[&str] = &[
    "michigan.gov",
    "detroitmi.gov",
    "waynecounty.com",
    "oakgov.com",
    "macombgov.org",
];

pub fn is_government_host(host: &str) -> bool {
    let h = host.to_lowercase();
    let h = h.trim_end_matches('.');
    GOVERNMENT_HOST_SUFFIXES.iter().any(|s| h.ends_with(s))
        || GOVERNMENT_DOMAINS
            .iter()
            .any(|d| h == *d || h.ends_with(&format!(".{d}")))
}

fn bare_host(h: &str) -> bool {
    !h.is_empty()
        && h.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
}

impl Source {
    /// The adapter type (`type`, or the type the older `portal` name means).
    pub fn kind(&self) -> &str {
        if let Some(t) = &self.type_ {
            return t;
        }
        match self.portal.as_deref() {
            Some("who_gho") => "odata",
            Some(p) => p,
            None => "",
        }
    }

    pub fn hosts(&self) -> Vec<&str> {
        std::iter::once(self.host.as_str())
            .chain(self.enrich_hosts.iter().map(String::as_str))
            .collect()
    }

    fn block(&self, name: &str) -> Option<&Value> {
        match name {
            "socrata" => self.socrata.as_ref(),
            "odata" => self.odata.as_ref(),
            "https_file" => self.https_file.as_ref(),
            "html_table" => self.html_table.as_ref(),
            "pdf_table" => self.pdf_table.as_ref(),
            "dashboard_export" => self.dashboard_export.as_ref(),
            _ => None,
        }
    }

    fn check(&self) -> Result<(), String> {
        if !bare_host(&self.host) {
            return Err("host must be a bare lower-case DNS name".into());
        }
        if self.enrich_hosts.iter().any(|h| !bare_host(h)) {
            return Err("enrich_hosts must be bare lower-case DNS names".into());
        }
        for u in [&self.api_url, &self.landing_url] {
            if !u.starts_with("https://") {
                return Err("publisher URLs must be https".into());
            }
        }
        if let Some(p) = &self.portal {
            if !["socrata", "who_gho", "https_csv", "tableau", "doi"].contains(&p.as_str()) {
                return Err(format!(
                    "portal {p:?} is not one of socrata, who_gho, https_csv, tableau, doi"
                ));
            }
        }
        if let Some(t) = &self.type_ {
            if !TYPE_NAMES.contains(&t.as_str()) {
                return Err(format!("type {t:?} is not an adapter type"));
            }
        }
        if let Some(c) = &self.conference {
            let ok = c.len() >= 2
                && c.len() <= 31
                && c.as_bytes()[0].is_ascii_lowercase()
                && c.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
            if !ok {
                return Err(
                    "a doi source names its conference key (lower case, e.g. idweek)".into(),
                );
            }
        }
        let mut years: Vec<i64> = self.supplements.iter().map(|s| s.year).collect();
        years.sort_unstable();
        if years.windows(2).any(|w| w[0] == w[1]) {
            return Err("a doi source lists each conference year once".into());
        }
        if self.portal.is_none() == self.type_.is_none() {
            return Err(
                "a source names its adapter type once: type (or, for one more release, portal), not both or neither"
                    .into(),
            );
        }
        let kind = self.kind();
        for name in TYPE_BLOCKS {
            if *name != kind && self.block(name).is_some() {
                return Err(format!(
                    "the {name} block applies only to type {name}; this source is type {kind}"
                ));
            }
        }
        if BLOCK_REQUIRED.contains(&kind) && self.block(kind).is_none() {
            return Err(format!(
                "a {kind} source gives its settings in a {kind} block"
            ));
        }
        // LEGACY_FIELDS: fields that belong to one type (conference_name also to html_table).
        let legacy: [(&str, &str, bool); 6] = [
            (
                "encoding",
                "https_csv",
                self.encoding.as_deref().is_some_and(|e| e != "utf-8"),
            ),
            ("reshape", "https_csv", self.reshape.is_some()),
            ("tableau", "tableau", self.tableau.is_some()),
            ("supplements", "doi", !self.supplements.is_empty()),
            ("enrich_hosts", "doi", !self.enrich_hosts.is_empty()),
            ("conference", "doi", self.conference.is_some()),
        ];
        for (name, owner, set) in legacy {
            if set && owner != kind {
                return Err(format!(
                    "{name} applies only to type {owner}; this source is type {kind}"
                ));
            }
        }
        if self.conference_name.is_some() && kind != "doi" && kind != "html_table" {
            return Err(format!(
                "conference_name applies only to type doi; this source is type {kind}"
            ));
        }
        let missing: Vec<&str> = match kind {
            "tableau" if self.tableau.is_none() => vec!["tableau"],
            "doi" => [
                ("supplements", self.supplements.is_empty()),
                ("conference", self.conference.is_none()),
                ("conference_name", self.conference_name.is_none()),
            ]
            .into_iter()
            .filter(|(_, m)| *m)
            .map(|(n, _)| n)
            .collect(),
            _ => vec![],
        };
        if !missing.is_empty() {
            return Err(format!("a {kind} source gives {}", missing.join(", ")));
        }
        if let Some(i) = self.min_interval_s {
            if !(i > 0.0 && i <= 3600.0 && i.is_finite()) {
                return Err("min_interval_s must be above 0 and at most 3600".into());
            }
        }
        if self.government_host && !is_government_host(&self.host) {
            return Err(format!(
                "government_host is accepted only for hosts on the reviewed list of government suffixes and domains; {} is not on it",
                self.host
            ));
        }
        if let Some(r) = &self.reshape {
            regex::Regex::new(&r.wide_to_long.key_pattern)
                .map_err(|e| format!("reshape key_pattern is not a valid pattern: {e}"))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GbdCause {
    pub condition: String,
    pub cause: String,
    #[serde(default)]
    pub pathogen: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gbd {
    #[serde(default)]
    pub location_column: Option<String>,
    #[serde(default)]
    pub causes: Vec<GbdCause>,
    #[serde(default)]
    pub no_cause: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum AliasReview {
    PublisherCodebook,
    PendingMaintainerReview,
    MaintainerReviewed,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionAlias {
    pub alias: String,
    pub label: String,
    pub source: String,
    pub review: AliasReview,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Conditions {
    #[serde(default)]
    pub dimension: Option<String>,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub aliases: Vec<ConditionAlias>,
    #[serde(default)]
    pub not_a_human_case_count: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApaCitation {
    pub author: String,
    #[serde(default)]
    pub publisher: Option<String>,
    #[serde(default)]
    pub year: Option<i64>,
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum DbtStatus {
    Pending,
    Exempt,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbtModels {
    pub status: DbtStatus,
    pub reason: String,
    #[serde(default)]
    pub tracked_in: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Discontinued {
    pub date: String,
    pub statement: String,
    pub source: String,
}

macro_rules! literal {
    ($name:ident { $($var:ident = $s:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
        pub enum $name { $(#[serde(rename = $s)] $var),+ }
        impl $name {
            pub fn as_str(self) -> &'static str { match self { $(Self::$var => $s),+ } }
        }
    };
}
pub(crate) use literal;

literal!(Level { Federal = "federal", State = "state", County = "county", City = "city", International = "international" });
literal!(Refresh { Daily = "daily", Weekly = "weekly", Monthly = "monthly", Quarterly = "quarterly", Annual = "annual", Irregular = "irregular" });
literal!(Status { Draft = "draft", Reviewed = "reviewed" });
literal!(Hosting { Public = "public", Private = "private" });
literal!(PrivateStore { Records = "records", Rows = "rows" });
literal!(Shape {
    SurveillanceSeries = "surveillance_series",
    FrequencyTable = "frequency_table",
    RateTable = "rate_table",
    EstimateTable = "estimate_table",
    RecordLevel = "record_level",
    Registry = "registry",
    WideIndicators = "wide_indicators",
});
literal!(IdArea {
    Hiv = "hiv", Stis = "stis", Hepatitis = "hepatitis", Tb = "tb", HaisAmr = "hais_amr",
    Respiratory = "respiratory", VaccinePreventable = "vaccine_preventable", Enteric = "enteric",
    VectorBorne = "vector_borne",
});
literal!(Models { PrivateTier = "private_tier" });

fn default_hosting() -> Hosting {
    Hosting::Private
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogEntry {
    pub id: String,
    pub title: String,
    pub agency: String,
    pub publisher: String,
    pub level: Level,
    #[serde(default)]
    pub country: Option<String>,
    pub research_areas: Vec<String>,
    #[serde(default)]
    pub id_areas: Vec<IdArea>,
    pub years: Years,
    pub geography: Vec<String>,
    pub shape: Shape,
    pub grain: String,
    pub refresh: Refresh,
    pub licence: Licence,
    pub citation: String,
    #[serde(default)]
    pub apa: Option<ApaCitation>,
    pub source: Source,
    pub codebook_url: String,
    #[serde(default)]
    pub caveats: Vec<String>,
    #[serde(default)]
    pub condition_caveats: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub gbd: Gbd,
    #[serde(default)]
    pub conditions: Conditions,
    pub contract: String,
    pub semantic_model: String,
    pub status: Status,
    #[serde(default = "default_hosting")]
    pub hosting: Hosting,
    #[serde(default)]
    pub private_store: Option<PrivateStore>,
    #[serde(default)]
    pub dbt_models: Option<DbtModels>,
    #[serde(default)]
    pub models: Option<Models>,
    #[serde(default)]
    pub discontinued: Option<Discontinued>,
}

impl CatalogEntry {
    /// public (stored), live (read per question) or private (its own private store): CatalogEntry.tier.
    pub fn tier(&self) -> &'static str {
        if self.private_store.is_some() {
            "private"
        } else if self.licence.redistribution {
            "public"
        } else {
            "live"
        }
    }

    pub(crate) fn parse(raw: Value, file: &str) -> Result<Self, RegistryError> {
        if let Value::Mapping(m) = &raw {
            if let Some(Value::Bool(_)) = m.get("private_store") {
                return Err(RegistryError(format!(
                    "{file}: private_store says what the store holds (records or rows), never true or false"
                )));
            }
        }
        let e: CatalogEntry =
            serde_yaml::from_value(raw).map_err(|e| RegistryError(format!("{file}: {e}")))?;
        e.check()
            .map_err(|why| RegistryError(format!("{file}: {why}")))?;
        Ok(e)
    }

    fn check(&self) -> Result<(), String> {
        let id_ok = self.id.len() >= 2
            && self.id.len() <= 63
            && self.id.as_bytes()[0].is_ascii_lowercase()
            && self
                .id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !id_ok {
            return Err("id must be snake_case, 2-63 chars".into());
        }
        self.licence.check()?;
        self.source.check()?;
        if self.models.is_some()
            && (self.private_store != Some(PrivateStore::Rows) || self.dbt_models.is_some())
        {
            return Err(
                "models: private_tier is for a private store of rows, without dbt_models".into(),
            );
        }
        if self.private_store == Some(PrivateStore::Rows)
            && self.models.is_none()
            && self.dbt_models.is_none()
        {
            return Err(
                "a private store of rows says where its models are (models or dbt_models)".into(),
            );
        }
        if self.private_store == Some(PrivateStore::Records)
            && (self.dbt_models.is_some() || self.models.is_some())
        {
            return Err("a private store of records is read through its compiled models; no dbt_models or models".into());
        }
        if self.dbt_models.is_some() && self.tier() == "live" {
            return Err("a live source has no dbt models to wait for; drop dbt_models".into());
        }
        if let Some(d) = &self.discontinued {
            let host = d
                .source
                .strip_prefix("https://")
                .and_then(|r| r.split(['/', '?', '#']).next())
                .unwrap_or("");
            if !self.source.hosts().contains(&host) {
                return Err("discontinued.source must be on the source's own host".into());
            }
        }
        if self.private_store.is_some()
            && (self.licence.redistribution || self.hosting == Hosting::Public)
        {
            return Err(
                "a private store is for a restricted licence that is not hosted publicly".into(),
            );
        }
        if self.hosting == Hosting::Public && !self.licence.redistribution {
            return Err("hosting: public needs a licence that allows redistribution".into());
        }
        Ok(())
    }
}
