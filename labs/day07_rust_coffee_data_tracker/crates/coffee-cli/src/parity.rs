//! `coffee parity <kind>`: read one JSON input per line, write one JSON answer per line, in the same shape the
//! bench's Python side writes, so the two can be compared line by line.

use anyhow::{Context, Result};
use coffee_core::bag_weight::{self, Option_, Product, Settings};
use coffee_core::models::{CatalogItem, Platform, Roaster, Variant};
use coffee_core::{classify, extract};
use coffee_crawl::{shopify, woocommerce};
use serde_json::{json, Value};
use std::io::{BufRead, Write};
use std::time::Instant;

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum Kind {
    Classify,
    Extract,
    Bag,
    Shopify,
    Woo,
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default()
}

/// A catalog item from a parity input: {title, product_type, tags, grams, body}.
pub fn item_of(v: &Value) -> CatalogItem {
    let grams = v["grams"].as_array().cloned().unwrap_or_default();
    CatalogItem {
        roaster_id: "parity.example".into(),
        product_id: "1".into(),
        handle: "h".into(),
        url: "https://parity.example/products/h".into(),
        title: v["title"].as_str().unwrap_or("").into(),
        platform: Platform::Shopify,
        vendor: String::new(),
        product_type: v["product_type"].as_str().unwrap_or("").into(),
        tags: strings(&v["tags"]),
        image: None,
        variants: grams
            .iter()
            .enumerate()
            .map(|(i, g)| Variant {
                variant_id: i.to_string(),
                title: String::new(),
                price_usd: None,
                currency: None,
                grams: g.as_i64().map(|g| g as i32),
                available: None,
            })
            .collect(),
        body_hash: String::new(),
        published_at: None,
        payload_hash: String::new(),
        body_text: v["body"].as_str().unwrap_or("").into(),
    }
    .normalized()
}

fn parity_roaster() -> Roaster {
    Roaster {
        roaster_id: "parity.example".into(),
        name: "Parity".into(),
        host: "www.parity.example".into(),
        platform: String::new(),
        city: String::new(),
        state: String::new(),
    }
}

/// An item as the bench compares it: the snapshot's fields, plus the body text the snapshot leaves out.
fn dumped(item: CatalogItem) -> Value {
    let body = item.body_text.clone();
    let mut v = serde_json::to_value(item).expect("an item serialises");
    v["body_text"] = Value::String(body);
    v
}

fn answer(kind: Kind, v: &Value) -> Value {
    match kind {
        Kind::Shopify => match shopify::parse_product(&v["product"], &parity_roaster(), v["currency"].as_str()) {
            Ok(item) => dumped(item),
            Err(_) => json!({"error": true}),
        },
        Kind::Woo => {
            let mut info = woocommerce::VariationInfo::default();
            for (k, p) in v["prices"].as_object().into_iter().flatten() {
                info.prices.insert(k.clone(), p.as_f64());
            }
            for (k, s) in v["stock"].as_object().into_iter().flatten() {
                info.stock.insert(k.clone(), s.as_bool());
            }
            info.gone = strings(&v["gone"]).into_iter().collect();
            match woocommerce::parse_product(&v["product"], &parity_roaster(), &info) {
                Ok(item) => dumped(item),
                Err(_) => json!({"error": true}),
            }
        }
        Kind::Classify => {
            let item = item_of(v);
            let d = classify::decision(&item);
            json!({"is_coffee": d.is_coffee(), "reason": d.reason(), "wholesale": classify::is_wholesale(&item)})
        }
        Kind::Extract => {
            let e = extract::rules(&item_of(v));
            json!({
                "origin_country": e.origin_country, "process": e.process, "roast_level": e.roast_level,
                "varietals": e.varietals, "elevation_masl_min": e.elevation_masl_min,
                "elevation_masl_max": e.elevation_masl_max, "tasting_notes": e.tasting_notes,
                "is_blend": e.is_blend, "is_decaf": e.is_decaf, "needs_llm": extract::needs_llm(&e),
            })
        }
        Kind::Bag => {
            let tags = strings(&v["tags"]);
            let opts: Vec<(Option<String>, Option<f64>, Option<i64>)> = v["options"]
                .as_array()
                .map(|a| a.iter().map(|o| (o[0].as_str().map(String::from), o[1].as_f64(), o[2].as_i64())).collect())
                .unwrap_or_default();
            let options: Vec<Option_> =
                opts.iter().map(|(t, p, s)| Option_ { title: t.as_deref(), price: *p, stored: *s }).collect();
            let product = Product {
                title: v["title"].as_str(),
                body: v["body"].as_str(),
                tags: &tags,
                handle: v["handle"].as_str(),
            };
            json!(bag_weight::product_grams(&product, &options, &Settings::default()))
        }
    }
}

/// Answer every line of stdin; report the compute time (excluding parsing and I/O) on stderr.
pub fn run(kind: Kind, repeat: usize) -> Result<()> {
    let stdin = std::io::stdin();
    let inputs: Vec<Value> = stdin
        .lock()
        .lines()
        .map(|l| serde_json::from_str(&l?).context("a parity input line"))
        .collect::<Result<_>>()?;
    let start = Instant::now();
    let mut answers = Vec::new();
    for _ in 0..repeat.max(1) {
        answers = inputs.iter().map(|v| answer(kind, v)).collect();
    }
    let elapsed = start.elapsed().as_secs_f64() / repeat.max(1) as f64;
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    for a in &answers {
        writeln!(out, "{a}")?;
    }
    eprintln!("{}", json!({"items": inputs.len(), "compute_s": elapsed, "peak_rss_kib": peak_rss_kib()}));
    Ok(())
}

/// This process's peak resident set (Linux `VmHWM`), in KiB; None elsewhere.
pub fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}
