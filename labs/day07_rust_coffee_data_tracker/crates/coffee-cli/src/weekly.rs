//! `coffee weekly`: a mini version of the weekly build. From the lake's snapshots, fetches and rules enrichments it
//! derives three marts, as the dbt models do in spirit (dim_roaster, dim_coffee, fct_price_event), and writes them as
//! JSON for the Go API. The dbt project itself, its gates and its public contracts are not ported.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use anyhow::Result;
use chrono::{NaiveDate, Utc};
use coffee_lake::{EnrichmentRow, FetchRow, Lake, SnapshotRow};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct Roaster {
    pub roaster_id: String,
    pub adapter: String,
    pub runs: usize,
    pub last_run: NaiveDate,
    pub products: usize,
    pub coffees: usize,
}

#[derive(Debug, Serialize)]
pub struct Bag {
    pub variant_id: String,
    pub title: Option<String>,
    pub grams: Option<i32>,
    pub price_usd: Option<f64>,
    pub currency: Option<String>,
    pub available: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct Coffee {
    pub coffee_id: String,
    pub roaster_id: String,
    pub title: String,
    pub url: String,
    pub first_seen: NaiveDate,
    pub last_seen: NaiveDate,
    pub is_current: bool,
    pub origin_country: Option<String>,
    pub process: Option<String>,
    pub roast_level: Option<String>,
    pub varietals: Vec<String>,
    pub tasting_notes: Vec<String>,
    pub is_decaf: Option<bool>,
    pub is_blend: Option<bool>,
    pub bags: Vec<Bag>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    New,
    Relisted,
    Price,
    Availability,
    Removed,
}

#[derive(Debug, Serialize)]
pub struct PriceEvent {
    pub coffee_id: String,
    pub roaster_id: String,
    pub variant_id: String,
    pub run_date: NaiveDate,
    pub event: Event,
    pub price_usd: Option<f64>,
    pub prev_price_usd: Option<f64>,
    pub available: Option<bool>,
    pub grams: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct Marts {
    pub roasters: Vec<Roaster>,
    pub coffees: Vec<Coffee>,
    pub price_events: Vec<PriceEvent>,
}

#[derive(Clone)]
struct Obs {
    price: Option<f64>,
    usd: bool,
    available: Option<bool>,
    grams: Option<i32>,
}

/// The marts from the lake's rows.
pub fn build(snapshots: &[SnapshotRow], fetches: &[FetchRow], enrichments: &[EnrichmentRow]) -> Marts {
    // A roaster's counted runs: one per run date, its latest batch; partial when that fetch was.
    let mut runs: BTreeMap<String, BTreeMap<NaiveDate, (String, bool, String)>> = BTreeMap::new();
    for f in fetches.iter().filter(|f| f.status == "ok" || f.status == "partial") {
        let e = runs.entry(f.roaster_id.clone()).or_default();
        let cur = e.entry(f.run_date).or_insert((f.batch_id.clone(), f.partial == Some(true), f.adapter.clone()));
        if f.batch_id > cur.0 {
            *cur = (f.batch_id.clone(), f.partial == Some(true), f.adapter.clone());
        }
    }
    let counted =
        |s: &SnapshotRow| runs.get(&s.roaster_id).and_then(|r| r.get(&s.run_date)).is_some_and(|r| r.0 == s.batch_id);
    let rows: Vec<&SnapshotRow> = snapshots.iter().filter(|s| counted(s)).collect();

    // bag -> run date -> observation (coffees only)
    let mut bags: BTreeMap<(String, String, String), BTreeMap<NaiveDate, Obs>> = BTreeMap::new();
    for s in rows.iter().filter(|s| s.is_coffee == Some(true)) {
        for v in &s.variants {
            let key = (s.roaster_id.clone(), s.product_id.clone(), v.variant_id.clone());
            let usd = v.currency.as_deref().is_none_or(|c| c == "USD");
            let obs = Obs { price: if usd { v.price_usd } else { None }, usd, available: v.available, grams: v.grams };
            bags.entry(key).or_default().insert(s.run_date, obs);
        }
    }
    let mut events = vec![];
    for ((roaster_id, product_id, variant_id), seen) in &bags {
        let roaster_runs = &runs[roaster_id];
        let (mut prev_obs, mut prev_complete, mut prev_usd, mut prev_avail): (
            Option<NaiveDate>,
            Option<NaiveDate>,
            Option<f64>,
            Option<bool>,
        ) = (None, None, None, None);
        let mut last_seen_obs: Option<&Obs> = None;
        let coffee_id = format!("{roaster_id}:{product_id}");
        for (&run, &(_, partial, _)) in roaster_runs {
            let push = |event, obs: Option<&Obs>, prev: Option<f64>, events: &mut Vec<PriceEvent>| {
                events.push(PriceEvent {
                    coffee_id: coffee_id.clone(),
                    roaster_id: roaster_id.clone(),
                    variant_id: variant_id.clone(),
                    run_date: run,
                    event,
                    price_usd: obs.and_then(|o| o.price),
                    prev_price_usd: prev,
                    available: obs.and_then(|o| o.available),
                    grams: obs.and_then(|o| o.grams).or(last_seen_obs.and_then(|o| o.grams)),
                });
            };
            match seen.get(&run) {
                Some(o) => {
                    let event = match (prev_obs, prev_complete) {
                        (None, _) => Some(Event::New),
                        (Some(p), Some(c)) if p < c => Some(Event::Relisted),
                        _ if o.usd && prev_usd.is_some() && o.price != prev_usd => Some(Event::Price),
                        _ if o.available != prev_avail => Some(Event::Availability),
                        _ => None,
                    };
                    if let Some(e) = event {
                        push(e, Some(o), prev_usd, &mut events);
                    }
                    prev_obs = Some(run);
                    if o.usd && o.price.is_some() {
                        prev_usd = o.price;
                    }
                    prev_avail = o.available;
                    last_seen_obs = Some(o);
                }
                // listed at the roaster's previous counted run, gone from this complete one
                None if !partial
                    && prev_obs.is_some()
                    && roaster_runs.range(..run).next_back().map(|(d, _)| *d) == prev_obs =>
                {
                    push(Event::Removed, None, prev_usd, &mut events);
                }
                None => {}
            }
            if !partial {
                prev_complete = Some(run);
            }
        }
    }

    let enrich: HashMap<(String, String), &EnrichmentRow> = {
        let mut m: HashMap<(String, String), &EnrichmentRow> = HashMap::new();
        for e in enrichments {
            let k = (e.roaster_id.clone(), e.product_id.clone());
            if m.get(&k).is_none_or(|old| e.extracted_at >= old.extracted_at) {
                m.insert(k, e);
            }
        }
        m
    };
    let mut by_coffee: BTreeMap<(String, String), Vec<&SnapshotRow>> = BTreeMap::new();
    for s in &rows {
        by_coffee.entry((s.roaster_id.clone(), s.product_id.clone())).or_default().push(s);
    }
    let mut coffees = vec![];
    for ((roaster_id, product_id), mut obs) in by_coffee {
        obs.sort_by_key(|s| s.run_date);
        let latest = *obs.last().expect("one observation");
        if latest.is_coffee != Some(true) {
            continue;
        }
        let last_run = *runs[&roaster_id].keys().next_back().expect("a run");
        let e = enrich.get(&(roaster_id.clone(), product_id.clone()));
        coffees.push(Coffee {
            coffee_id: format!("{roaster_id}:{product_id}"),
            roaster_id,
            title: latest.title.clone(),
            url: latest.url.clone(),
            first_seen: obs[0].run_date,
            last_seen: latest.run_date,
            is_current: latest.run_date == last_run,
            origin_country: e.and_then(|e| e.origin_country.clone()),
            process: e.and_then(|e| e.process.clone()),
            roast_level: e.and_then(|e| e.roast_level.clone()),
            varietals: e.map(|e| e.varietals.clone()).unwrap_or_default(),
            tasting_notes: e.map(|e| e.tasting_notes.clone()).unwrap_or_default(),
            is_decaf: e.and_then(|e| e.is_decaf),
            is_blend: e.and_then(|e| e.is_blend),
            bags: latest
                .variants
                .iter()
                .map(|v| Bag {
                    variant_id: v.variant_id.clone(),
                    title: v.title.clone(),
                    grams: v.grams,
                    price_usd: v.price_usd,
                    currency: v.currency.clone(),
                    available: v.available,
                })
                .collect(),
        });
    }
    let roasters = runs
        .iter()
        .map(|(id, rs)| {
            let (&last_run, (batch, _, adapter)) = rs.iter().next_back().expect("a run");
            let last: Vec<&&SnapshotRow> =
                rows.iter().filter(|s| &s.roaster_id == id && &s.batch_id == batch).collect();
            let products: BTreeSet<&str> = last.iter().map(|s| s.product_id.as_str()).collect();
            Roaster {
                roaster_id: id.clone(),
                adapter: adapter.clone(),
                runs: rs.len(),
                last_run,
                products: products.len(),
                coffees: last.iter().filter(|s| s.is_coffee == Some(true)).count(),
            }
        })
        .collect();
    events.sort_by(|a, b| (a.run_date, &a.coffee_id, &a.variant_id).cmp(&(b.run_date, &b.coffee_id, &b.variant_id)));
    Marts { roasters, coffees, price_events: events }
}

/// Read the lake, build the marts and write them to `out` as JSON (replacing an earlier export; the lake itself is
/// never rewritten).
pub fn run(lake: &Lake, out: &Path) -> Result<()> {
    let marts = build(&lake.read::<SnapshotRow>()?, &lake.read::<FetchRow>()?, &lake.read::<EnrichmentRow>()?);
    std::fs::create_dir_all(out)?;
    let write = |name: &str, v: &dyn erased::Json| -> Result<()> {
        let tmp = out.join(format!(".{name}.tmp"));
        std::fs::write(&tmp, v.json()?)?;
        std::fs::rename(&tmp, out.join(name))?;
        Ok(())
    };
    write("roasters.json", &marts.roasters)?;
    write("coffees.json", &marts.coffees)?;
    write("price_events.json", &marts.price_events)?;
    let manifest = serde_json::json!({
        "generated_at": Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "roasters": marts.roasters.len(), "coffees": marts.coffees.len(), "price_events": marts.price_events.len(),
    });
    write("manifest.json", &manifest)?;
    println!("{manifest}");
    Ok(())
}

mod erased {
    pub trait Json {
        fn json(&self) -> serde_json::Result<String>;
    }

    impl<T: serde::Serialize> Json for T {
        fn json(&self) -> serde_json::Result<String> {
            serde_json::to_string_pretty(self)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixtures_give_every_kind_of_event() {
        let root = std::env::temp_dir().join(format!("coffee-weekly-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let lake = Lake::local(root.join("lake")).unwrap();
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/stores");
        crate::ingest::run(&fixtures, &lake).unwrap();
        crate::ingest::run(&fixtures, &lake).unwrap(); // a rerun adds batches; the latest per run date counts
        let m = build(&lake.read().unwrap(), &lake.read().unwrap(), &lake.read().unwrap());
        let count = |e: Event| m.price_events.iter().filter(|x| x.event == e).count();
        assert_eq!(
            (count(Event::New), count(Event::Price), count(Event::Availability), count(Event::Removed)),
            (10, 3, 2, 1)
        );
        assert_eq!(m.roasters.iter().map(|r| r.runs).collect::<Vec<_>>(), vec![2, 2]);
        let kenya = m.coffees.iter().find(|c| c.title.starts_with("Kenya")).unwrap();
        assert!(!kenya.is_current);
        assert!(m.coffees.iter().all(|c| !c.title.contains("Mug") && !c.title.contains("Kettle")));
        std::fs::remove_dir_all(&root).unwrap();
    }
}
