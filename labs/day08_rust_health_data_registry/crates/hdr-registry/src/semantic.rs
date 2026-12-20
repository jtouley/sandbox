//! semantic/*.yaml: one dbt-style semantic model per dataset, every struct strict (unknown keys refused), as the
//! Python's pydantic models are. Ported: the field shapes and literal values of every model, and the
//! SemanticModel's entity checks. Not ported: the per-model validators of Series, GenericSeries, Breakdown and
//! Metric (see the README).

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::catalog::literal;

literal!(DimType { Categorical = "categorical", Time = "time" });
literal!(Grain { Week = "week", Year = "year", Season = "season", SchoolYear = "school_year", SurveyCycle = "survey_cycle", PeriodEnd = "period_end" });
literal!(MeasureKind {
    Count = "count", RecordCount = "record_count", RunningCount = "running_count", Maximum = "maximum",
    Rate = "rate", RunningRate = "running_rate", Estimate = "estimate", LowerBound = "lower_bound",
    UpperBound = "upper_bound", Percent = "percent",
});
literal!(EntityType { Primary = "primary", Foreign = "foreign" });
literal!(Aggregation { Sum = "sum", None = "none", CumulativeLatest = "cumulative_latest" });
literal!(Stage { Provisional = "provisional", Finalized = "finalized" });
literal!(SeriesMeasure {
    Cases = "cases", Deaths = "deaths", Hospitalized = "hospitalized", Rate = "rate", Percent = "percent",
    Estimate = "estimate", Population = "population",
});
literal!(BreakdownKind { Sex = "sex", AgeGroup = "age_group", RaceEthnicity = "race_ethnicity" });
literal!(ResolutionPolicy { RequireDomainReview = "require_domain_review" });

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dimension {
    pub name: String,
    pub column: String,
    #[serde(rename = "type")]
    pub type_: DimType,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub non_additive: Option<bool>,
    #[serde(default)]
    pub non_additive_reason: Option<String>,
    #[serde(default)]
    pub additive_measures: Vec<String>,
    #[serde(default)]
    pub grain: Option<Grain>,
    #[serde(default)]
    pub separator: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Suppression {
    pub low: i64,
    pub high: i64,
    pub flag: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Measure {
    pub name: String,
    pub column: String,
    pub kind: MeasureKind,
    #[serde(default)]
    pub unit: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub added_up: Option<String>,
    #[serde(default)]
    pub suppressed: Option<Suppression>,
    #[serde(default)]
    pub entity: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entity {
    pub name: String,
    #[serde(rename = "type")]
    pub type_: EntityType,
    pub columns: Vec<String>,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Uncertainty {
    pub lower: String,
    pub upper: String,
}

/// `Uncertainty | Literal["none"] | None`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum UncertaintySpec {
    Columns(Uncertainty),
    Word(NoneWord),
}
literal!(NoneWord { None = "none" });

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Restatement {
    pub measure: String,
    pub resolution_policy: ResolutionPolicy,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalizedPair {
    pub provisional: String,
    pub finalized: String,
    pub evidence: String,
    pub quote: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Finalizes {
    pub dataset: String,
    pub condition_dimension: String,
    pub labels: Vec<FinalizedPair>,
    #[serde(default)]
    pub areas: Vec<FinalizedPair>,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metric {
    pub name: String,
    pub description: String,
    pub measure: String,
    pub aggregation: Aggregation,
    #[serde(default = "yes")]
    pub exclude_total_rows: bool,
    #[serde(default)]
    pub filters: Vec<String>,
    #[serde(default)]
    pub uncertainty: Option<UncertaintySpec>,
    #[serde(default)]
    pub uncertainty_reason: Option<String>,
    #[serde(default)]
    pub order_by: Option<String>,
    #[serde(default)]
    pub restated_by: Option<Restatement>,
    #[serde(default)]
    pub single_value_of: Vec<String>,
    #[serde(default)]
    pub newest_release: Option<String>,
    #[serde(default)]
    pub newest_release_across: Vec<String>,
    #[serde(default)]
    pub publication_stage: Option<Stage>,
    #[serde(default)]
    pub finalizes: Option<Finalizes>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgeBand {
    pub min: u32,
    #[serde(default)]
    pub max: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublisherAgeAdjusted {
    pub metric: String,
    #[serde(default)]
    pub by: Option<String>,
}

/// A filter value: `str | int | list[str | int]`.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum FilterValue {
    Int(i64),
    Str(String),
    List(Vec<Scalar>),
}
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Scalar {
    Int(i64),
    Str(String),
}

impl FilterValue {
    pub fn values(&self) -> Vec<String> {
        let s = |x: &Scalar| match x {
            Scalar::Int(i) => i.to_string(),
            Scalar::Str(s) => s.clone(),
        };
        match self {
            FilterValue::Int(i) => vec![i.to_string()],
            FilterValue::Str(v) => vec![v.clone()],
            FilterValue::List(xs) => xs.iter().map(s).collect(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Series {
    pub condition: String,
    pub label: String,
    pub metric: String,
    pub measure: SeriesMeasure,
    #[serde(default)]
    pub filters: BTreeMap<String, FilterValue>,
    #[serde(default)]
    pub location_dimension: Option<String>,
    #[serde(default)]
    pub place_coverage: Option<String>,
    #[serde(default)]
    pub place_unconfirmed: Vec<String>,
    pub time_dimension: String,
    #[serde(default)]
    pub case_status: Option<String>,
    #[serde(default)]
    pub case_definition: Option<String>,
    #[serde(default)]
    pub week_dimension: Option<String>,
    #[serde(default)]
    pub age_dimension: Option<String>,
    #[serde(default)]
    pub ages: Option<AgeBand>,
    #[serde(default)]
    pub asked_with: Vec<String>,
    #[serde(default)]
    pub publisher_age_adjusted: Option<PublisherAgeAdjusted>,
    #[serde(default)]
    pub group_metric: Option<String>,
    #[serde(default)]
    pub no_gbd_measure: Option<String>,
    #[serde(default)]
    pub limit_of: Option<String>,
    #[serde(default)]
    pub count_of_group: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericSeries {
    pub metric: String,
    pub measure: SeriesMeasure,
    #[serde(default)]
    pub filters: BTreeMap<String, FilterValue>,
    #[serde(default)]
    pub location_dimension: Option<String>,
    #[serde(default)]
    pub place_coverage: Option<String>,
    pub time_dimension: String,
    #[serde(default)]
    pub case_status: Option<String>,
    #[serde(default)]
    pub case_definition: Option<String>,
    #[serde(default)]
    pub week_dimension: Option<String>,
    #[serde(default)]
    pub age_dimension: Option<String>,
    #[serde(default)]
    pub ages: Option<AgeBand>,
    #[serde(default)]
    pub asked_with: Vec<String>,
    #[serde(default)]
    pub label_template: Option<String>,
    #[serde(default)]
    pub publisher_age_adjusted: Option<PublisherAgeAdjusted>,
    #[serde(default)]
    pub group_metric: Option<String>,
}

fn default_breakdown_label() -> String {
    "{label}, {value}".into()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Breakdown {
    pub by: BreakdownKind,
    pub dimension: String,
    #[serde(default)]
    pub filters: BTreeMap<String, String>,
    #[serde(default)]
    pub metrics: BTreeMap<String, String>,
    #[serde(default = "default_breakdown_label")]
    pub label: String,
    pub source: String,
    #[serde(default)]
    pub label_groups: BTreeMap<String, String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub value_labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionSynonym {
    pub synonym: String,
    pub labels: Vec<String>,
    pub kind: String,
    pub source: String,
    pub quote: String,
    pub note: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticModel {
    pub dataset: String,
    pub version: String,
    pub dimensions: Vec<Dimension>,
    pub measures: Vec<Measure>,
    pub metrics: Vec<Metric>,
    #[serde(default)]
    pub series: Vec<Series>,
    #[serde(default)]
    pub generic_series: Vec<GenericSeries>,
    #[serde(default)]
    pub condition_synonyms: Vec<ConditionSynonym>,
    #[serde(default)]
    pub breakdowns: Vec<Breakdown>,
    #[serde(default)]
    pub entities: Vec<Entity>,
}

impl SemanticModel {
    pub fn primary_entity(&self) -> Option<&Entity> {
        self.entities
            .iter()
            .find(|e| e.type_ == EntityType::Primary)
    }
    pub fn dimension(&self, name: &str) -> Option<&Dimension> {
        self.dimensions.iter().find(|d| d.name == name)
    }
    pub fn measure(&self, name: &str) -> Option<&Measure> {
        self.measures.iter().find(|m| m.name == name)
    }
    pub fn metric(&self, name: &str) -> Option<&Metric> {
        self.metrics.iter().find(|m| m.name == name)
    }

    pub(crate) fn check(&self) -> Result<(), String> {
        let mut names: Vec<&str> = self.entities.iter().map(|e| e.name.as_str()).collect();
        names.sort_unstable();
        if names.windows(2).any(|w| w[0] == w[1]) {
            return Err("a semantic model names each entity once".into());
        }
        if self
            .entities
            .iter()
            .filter(|e| e.type_ == EntityType::Primary)
            .count()
            > 1
        {
            return Err("a semantic model has at most one primary entity, its own key".into());
        }
        if self.entities.iter().any(|e| e.columns.is_empty()) {
            return Err("an entity names at least one column".into());
        }
        let primary = self.primary_entity();
        for m in &self.measures {
            if let Some(ent) = &m.entity {
                if !primary.is_some_and(|p| &p.name == ent && p.columns.contains(&m.column)) {
                    return Err(format!(
                        "measure {}: entity names this model's primary entity, and its column is one of that entity's columns",
                        m.name
                    ));
                }
            }
        }
        for d in &self.dimensions {
            if d.grain.is_some() && d.type_ != DimType::Time {
                return Err(format!(
                    "dimension {}: grain only goes on a time dimension",
                    d.name
                ));
            }
            if d.non_additive_reason.is_some() && d.non_additive != Some(true) {
                return Err(format!(
                    "dimension {}: non_additive_reason only goes with non_additive: true",
                    d.name
                ));
            }
            if !d.additive_measures.is_empty() && d.non_additive != Some(true) {
                return Err(format!(
                    "dimension {}: additive_measures only goes with non_additive: true",
                    d.name
                ));
            }
        }
        Ok(())
    }
}
