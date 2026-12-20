//! `coffee crawl`: one polite pass over a few roasters from the registry CSV, through coffee-crawl only. Every
//! request is logged; results go to a local lake and a local summary, never anywhere else.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use coffee_core::models::Roaster;
use coffee_crawl::netguard::NetPolicy;
use coffee_crawl::pace::PlatformLimiter;
use coffee_crawl::{shopify, woocommerce, PoliteClient};
use coffee_lake::{BatchId, BodyRow, Lake};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::ingest::{Rows, Run};

/// The most roasters and requests one live pass may use, whatever the flags say.
pub const MAX_ROASTERS: usize = 5;
pub const MAX_REQUESTS: usize = 200;

pub struct Options {
    pub roasters_csv: PathBuf,
    pub shared_hosts_csv: Option<PathBuf>,
    pub count: usize,
    pub max_requests: usize,
    pub salt: String,
    pub log: PathBuf,
    pub out: PathBuf,
    pub lake: PathBuf,
    pub via_proxy: bool,
    pub dry_run: bool,
}

/// The registry's rows that may be crawled here: on Shopify or WooCommerce, not opted out, not an alias, with a
/// host that isn't a shared not-a-roaster host.
pub fn eligible(roasters_csv: &Path, shared_hosts_csv: Option<&Path>) -> Result<Vec<Roaster>> {
    let mut not_roaster: HashSet<String> = HashSet::new();
    if let Some(p) = shared_hosts_csv {
        let mut r = csv::Reader::from_path(p)?;
        let h = r.headers()?.clone();
        let (host, kind) = (h.iter().position(|c| c == "host"), h.iter().position(|c| c == "kind"));
        for rec in r.records() {
            let rec = rec?;
            if let (Some(hi), Some(ki)) = (host, kind) {
                if rec.get(ki) == Some("not_a_roaster") {
                    not_roaster.insert(rec.get(hi).unwrap_or("").to_lowercase());
                }
            }
        }
    }
    let mut r = csv::Reader::from_path(roasters_csv).with_context(|| format!("{}", roasters_csv.display()))?;
    let h = r.headers()?.clone();
    let col = |name: &str| h.iter().position(|c| c == name).with_context(|| format!("roasters.csv has no {name}"));
    let (id, name, host, platform, opted, alias) =
        (col("roaster_id")?, col("name")?, col("final_host")?, col("platform")?, col("opted_out")?, col("alias_of")?);
    let mut out = vec![];
    for rec in r.records() {
        let rec = rec?;
        let get = |i: usize| rec.get(i).unwrap_or("").trim().to_string();
        let (h, p) = (get(host).to_lowercase(), get(platform));
        let shared = not_roaster.iter().any(|s| h == *s || h.ends_with(&format!(".{s}")));
        if !matches!(p.as_str(), "shopify" | "woocommerce")
            || get(opted) != "false"
            || !get(alias).is_empty()
            || h.is_empty()
            || shared
        {
            continue;
        }
        out.push(Roaster {
            roaster_id: get(id),
            name: get(name),
            host: h,
            platform: p,
            city: String::new(),
            state: String::new(),
        });
    }
    Ok(out)
}

/// A deterministic choice: in the order of a salted hash of their ids, taking each platform in turn, so a small pass
/// covers both adapters.
pub fn choose(mut roasters: Vec<Roaster>, count: usize, salt: &str) -> Vec<Roaster> {
    roasters.sort_by_cached_key(|r| hex::encode(Sha256::digest(format!("{salt}:{}", r.roaster_id))));
    let mut by_platform: Vec<std::collections::VecDeque<Roaster>> = vec![];
    for r in roasters {
        match by_platform.iter_mut().find(|q| q[0].platform == r.platform) {
            Some(q) => q.push_back(r),
            None => by_platform.push(std::collections::VecDeque::from([r])),
        }
    }
    let mut out = vec![];
    while out.len() < count && by_platform.iter().any(|q| !q.is_empty()) {
        for q in by_platform.iter_mut() {
            if out.len() < count {
                out.extend(q.pop_front());
            }
        }
    }
    out
}

/// A product id and its sizes: (variant id, price, currency).
type ProductPrices = (String, Vec<(String, Option<f64>, Option<String>)>);

#[derive(Serialize)]
struct StoreResult {
    roaster_id: String,
    platform: String,
    status: String,
    error: Option<String>,
    refused: bool,
    pages: usize,
    requests: usize,
    seconds: f64,
    products: Vec<ProductPrices>,
}

pub fn run(o: &Options) -> Result<()> {
    if o.count > MAX_ROASTERS || o.max_requests > MAX_REQUESTS {
        bail!("a live pass is capped at {MAX_ROASTERS} roasters and {MAX_REQUESTS} requests");
    }
    let chosen = choose(eligible(&o.roasters_csv, o.shared_hosts_csv.as_deref())?, o.count, &o.salt);
    if o.dry_run {
        for r in &chosen {
            println!("{} {} {}", r.roaster_id, r.platform, r.host);
        }
        return Ok(());
    }
    let policy = if o.via_proxy {
        let p = std::env::var("HTTPS_PROXY").or_else(|_| std::env::var("https_proxy")).context("no HTTPS_PROXY")?;
        NetPolicy::via_proxy(&p)
    } else {
        NetPolicy::public()
    };
    if let Some(parent) = o.log.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let log = std::fs::OpenOptions::new().create(true).append(true).open(&o.log)?;
    let mut client = PoliteClient::new(policy, o.max_requests)?.log_to(log);
    let shopify_limiter = PlatformLimiter::shopify();
    let lake = Lake::local(&o.lake)?;
    let run_date = Utc::now().date_naive();
    let batch = BatchId::new(Utc::now());
    let run = Run { run_date, batch: &batch, fetched_at: Utc::now() };
    let mut rows = Rows::default();
    let mut bodies: HashSet<String> = lake.read::<BodyRow>()?.into_iter().map(|b| b.body_hash).collect();
    let mut results = vec![];
    for r in &chosen {
        let (before, t) = (client.requests_sent(), Instant::now());
        let got = match r.platform.as_str() {
            "shopify" => shopify::fetch(&mut client, r, &shopify_limiter),
            _ => woocommerce::fetch(&mut client, r),
        };
        let (requests, seconds) = (client.requests_sent() - before, t.elapsed().as_secs_f64());
        let error = got.error.as_ref().map(|e| e.to_string());
        rows.add(&run, r, &r.platform, &got.items, error.clone(), got.pages, requests, seconds, &mut bodies);
        let status = match (&got.error, got.items.is_empty()) {
            (None, _) => "ok",
            (Some(_), false) => "partial",
            (Some(_), true) => "failed",
        };
        eprintln!("{}: {status}, {} products, {requests} requests, {seconds:.1} s", r.roaster_id, got.items.len());
        results.push(StoreResult {
            roaster_id: r.roaster_id.clone(),
            platform: r.platform.clone(),
            status: status.into(),
            refused: got.error.as_ref().is_some_and(|e| e.is_refusal()),
            error,
            pages: got.pages,
            requests,
            seconds,
            products: got
                .items
                .iter()
                .map(|i| {
                    let vs =
                        i.variants.iter().map(|v| (v.variant_id.clone(), v.price_usd, v.currency.clone())).collect();
                    (i.product_id.clone(), vs)
                })
                .collect(),
        });
    }
    rows.write(&lake, run_date, &batch)?;
    std::fs::create_dir_all(o.out.parent().unwrap_or(Path::new(".")))?;
    std::fs::write(&o.out, serde_json::to_string_pretty(&results)?)?;
    eprintln!("{} requests in all; log: {}; results: {}", client.requests_sent(), o.log.display(), o.out.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eligibility_and_choice() {
        let dir = std::env::temp_dir().join(format!("coffee-crawl-csv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let csv = dir.join("roasters.csv");
        std::fs::write(
            &csv,
            "roaster_id,name,city,state,sources,locations,confidence,tagged_roastery,roast_in_name,opted_out,final_host,platform,last_probed,country,alias_of\n\
             a.example,A,,,x,1,,false,true,false,www.a.example,shopify,,US,\n\
             b.example,B,,,x,1,,false,true,true,b.example,shopify,,US,\n\
             c.example,C,,,x,1,,false,true,false,c.example,woocommerce,,US,a.example\n\
             d.example,D,,,x,1,,false,true,false,d.example,squarespace?,,US,\n\
             e.example,E,,,x,1,,false,true,false,shop.e.example,woocommerce,,US,\n\
             f.example,F,,,x,1,,false,true,false,f.myshop.example,shopify,,US,\n",
        )
        .unwrap();
        let shared = dir.join("shared.csv");
        std::fs::write(&shared, "host,kind\nmyshop.example,not_a_roaster\n").unwrap();
        let ok = eligible(&csv, Some(&shared)).unwrap();
        let ids: Vec<_> = ok.iter().map(|r| r.roaster_id.as_str()).collect();
        assert_eq!(ids, vec!["a.example", "e.example"]);
        assert_eq!(choose(ok.clone(), 1, "s"), choose(ok.clone(), 1, "s"));
        let both: Vec<_> = choose(ok, 2, "s").into_iter().map(|r| r.platform).collect();
        assert!(both.contains(&"shopify".to_string()) && both.contains(&"woocommerce".to_string()));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
