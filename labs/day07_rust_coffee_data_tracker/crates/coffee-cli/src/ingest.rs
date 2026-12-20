//! `coffee ingest`: stored store payloads (fixtures) into the local lake, as one crawl run per date folder; and the
//! rows one store's fetch adds, which the live crawl shares.

use std::collections::HashSet;
use std::path::Path;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use coffee_core::models::{CatalogItem, Roaster};
use coffee_core::{classify, extract};
use coffee_crawl::{shopify, woocommerce};
use coffee_lake::{BatchId, BodyRow, EnrichmentRow, FetchRow, Lake, SnapshotRow, VariantRow};
use serde_json::Value;

/// One store's fetch, ready to write.
pub struct Run<'a> {
    pub run_date: NaiveDate,
    pub batch: &'a BatchId,
    pub fetched_at: DateTime<Utc>,
}

#[derive(Default)]
pub struct Rows {
    pub snapshots: Vec<SnapshotRow>,
    pub bodies: Vec<BodyRow>,
    pub enrichments: Vec<EnrichmentRow>,
    pub fetches: Vec<FetchRow>,
}

fn label<T: serde::Serialize>(v: &Option<T>) -> Option<String> {
    v.as_ref().and_then(|x| serde_json::to_value(x).ok()).and_then(|x| x.as_str().map(String::from))
}

impl Rows {
    /// The snapshot, body and rules-enrichment rows of one store's items, and its fetch row.
    #[allow(clippy::too_many_arguments)]
    pub fn add(
        &mut self,
        run: &Run,
        roaster: &Roaster,
        adapter: &str,
        items: &[CatalogItem],
        error: Option<String>,
        pages: usize,
        requests: usize,
        duration_s: f64,
        known_bodies: &mut HashSet<String>,
    ) {
        let mut coffees = 0;
        for item in items {
            let d = classify::decision(item);
            coffees += usize::from(d.is_coffee());
            self.snapshots.push(SnapshotRow {
                run_date: run.run_date,
                batch_id: run.batch.as_str().into(),
                fetched_at: run.fetched_at,
                roaster_id: item.roaster_id.clone(),
                product_id: item.product_id.clone(),
                handle: item.handle.clone(),
                url: item.url.clone(),
                title: item.title.clone(),
                platform: item.platform.as_str().into(),
                vendor: Some(item.vendor.clone()),
                product_type: Some(item.product_type.clone()),
                tags: item.tags.clone(),
                image: item.image.clone(),
                body_hash: Some(item.body_hash.clone()),
                variants: item
                    .variants
                    .iter()
                    .map(|v| VariantRow {
                        variant_id: v.variant_id.clone(),
                        title: Some(v.title.clone()),
                        price_usd: v.price_usd,
                        grams: v.grams,
                        available: v.available,
                        currency: v.currency.clone(),
                    })
                    .collect(),
                is_coffee: Some(d.is_coffee()),
                published_at: item.published_at,
                payload_hash: Some(item.payload_hash.clone()),
            });
            if !item.body_hash.is_empty() && known_bodies.insert(item.body_hash.clone()) {
                self.bodies.push(BodyRow {
                    body_hash: item.body_hash.clone(),
                    body_text: item.body_text.clone(),
                    first_seen_run: run.run_date,
                });
            }
            if d.is_coffee() {
                let e = extract::rules(item);
                self.enrichments.push(EnrichmentRow {
                    extracted_at: run.fetched_at,
                    roaster_id: item.roaster_id.clone(),
                    product_id: item.product_id.clone(),
                    body_hash: item.body_hash.clone(),
                    method: "rules".into(),
                    needs_llm: Some(extract::needs_llm(&e)),
                    origin_country: e.origin_country.clone(),
                    origin_region: e.origin_region.clone(),
                    producer: e.producer.clone(),
                    process: label(&e.process),
                    varietals: e.varietals.clone(),
                    elevation_masl_min: e.elevation_masl_min,
                    elevation_masl_max: e.elevation_masl_max,
                    roast_level: label(&e.roast_level),
                    tasting_notes: e.tasting_notes.clone(),
                    is_blend: e.is_blend,
                    is_decaf: e.is_decaf,
                });
            }
        }
        let partial = error.is_some() && !items.is_empty();
        self.fetches.push(FetchRow {
            run_date: run.run_date,
            batch_id: run.batch.as_str().into(),
            fetched_at: run.fetched_at,
            roaster_id: roaster.roaster_id.clone(),
            adapter: adapter.into(),
            status: match (&error, partial) {
                (None, _) => "ok",
                (Some(_), true) => "partial",
                (Some(_), false) => "failed",
            }
            .into(),
            error,
            products: Some(items.len() as i32),
            coffees: Some(coffees as i32),
            pages: Some(pages as i32),
            requests: Some(requests as i32),
            duration_s: Some(duration_s),
            code_version: Some(concat!("coffee-rust ", env!("CARGO_PKG_VERSION")).into()),
            partial: Some(partial),
        });
    }

    pub fn write(&self, lake: &Lake, run_date: NaiveDate, batch: &BatchId) -> Result<()> {
        lake.write_partition(run_date, batch, None, &self.snapshots)?;
        lake.write_partition(run_date, batch, None, &self.bodies)?;
        lake.write_partition(run_date, batch, Some("rules"), &self.enrichments)?;
        lake.write_partition(run_date, batch, None, &self.fetches)?;
        Ok(())
    }
}

/// The products a stored payload holds: a Shopify page (`{"products": [...]}`) or a Store API listing (`[...]`).
pub fn parse_payload(platform: &str, payload: &Value, roaster: &Roaster) -> Result<Vec<CatalogItem>> {
    match platform {
        "shopify" => {
            let products = payload["products"].as_array().context("a Shopify payload has a products list")?;
            products.iter().map(|p| Ok(shopify::parse_product(p, roaster, None)?)).collect()
        }
        "woocommerce" => {
            let products = payload.as_array().context("a Store API listing is a list")?;
            Ok(woocommerce::parse_listing(products, roaster)?)
        }
        other => bail!("no adapter for platform {other:?}"),
    }
}

/// Every `<run_date>/<roaster_id>__<platform>.json` under `dir`, one lake batch per date.
pub fn run(dir: &Path, lake: &Lake) -> Result<()> {
    let mut dates: Vec<_> =
        std::fs::read_dir(dir)?.filter_map(|e| e.ok()).map(|e| e.path()).filter(|p| p.is_dir()).collect();
    dates.sort();
    let mut bodies: HashSet<String> = lake.read::<BodyRow>()?.into_iter().map(|b| b.body_hash).collect();
    for date_dir in dates {
        let name = date_dir.file_name().unwrap_or_default().to_string_lossy().to_string();
        let run_date = NaiveDate::parse_from_str(&name, "%Y-%m-%d").with_context(|| format!("{name}: not a date"))?;
        let fetched_at = run_date.and_hms_opt(12, 0, 0).expect("noon").and_utc();
        let batch = BatchId::new(Utc::now());
        let run = Run { run_date, batch: &batch, fetched_at };
        let mut rows = Rows::default();
        let mut files: Vec<_> = std::fs::read_dir(&date_dir)?.filter_map(|e| e.ok()).map(|e| e.path()).collect();
        files.sort();
        for f in files.iter().filter(|f| f.extension().is_some_and(|x| x == "json")) {
            let stem = f.file_stem().unwrap_or_default().to_string_lossy().to_string();
            let (roaster_id, platform) =
                stem.split_once("__").with_context(|| format!("{stem}: <roaster>__<platform>"))?;
            let roaster = Roaster {
                roaster_id: roaster_id.into(),
                name: roaster_id.into(),
                host: roaster_id.into(),
                platform: platform.into(),
                city: String::new(),
                state: String::new(),
            };
            let payload: Value = serde_json::from_slice(&std::fs::read(f)?)?;
            let items = parse_payload(platform, &payload, &roaster)?;
            rows.add(&run, &roaster, platform, &items, None, 1, 0, 0.0, &mut bodies);
        }
        rows.write(lake, run_date, &batch)?;
        println!(
            "{run_date}: batch {} wrote {} snapshots, {} bodies, {} enrichments, {} fetches",
            batch.as_str(),
            rows.snapshots.len(),
            rows.bodies.len(),
            rows.enrichments.len(),
            rows.fetches.len()
        );
    }
    Ok(())
}
