//! `hdr`: the Rust port's command line.

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use clap::{Parser, Subcommand};
use serde_json::{json, Value};

mod stats;

#[derive(Parser)]
#[command(
    name = "hdr",
    about = "health-data-registry, the Rust port (a development environment)"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Load and cross-check every catalog entry, contract and semantic model under ROOT.
    Validate {
        #[arg(long)]
        root: PathBuf,
    },
    /// Guard SQL against the fuzz harness's tables: one {"sql": ...} per line in, one verdict per line out.
    GuardSql {
        #[arg(long)]
        jsonl: PathBuf,
        #[arg(long, default_value_t = 100)]
        max_rows: u64,
    },
    /// Check links ({"url": ...} lines) or addresses ({"ip": ...} lines) with the fetch guard.
    GuardFetch {
        #[arg(long)]
        jsonl: PathBuf,
        #[arg(long, value_delimiter = ',', default_value = "data.cdc.gov")]
        hosts: Vec<String>,
    },
    /// Answer stats calls ({"fn", "args"} lines), as bench/py_stats.py does with the original.
    Stats {
        #[arg(long)]
        jsonl: PathBuf,
    },
    /// Build a snapshot from newline-delimited JSON records on disk (synthetic fixtures), into LAKE.
    RefreshFromFixture {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        lake: PathBuf,
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        file: PathBuf,
    },
    /// Fetch one public-domain Socrata source from its catalogued host into LAKE (robots.txt, pace, cap).
    Refresh {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        lake: PathBuf,
        dataset: String,
        #[arg(long)]
        max_rows: Option<u64>,
        #[arg(long, default_value_t = 10.0)]
        min_interval_s: f64,
        #[arg(long, default_value_t = 50)]
        max_requests: usize,
    },
    /// get_series: observed values per place and year.
    Series {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        lake: PathBuf,
        condition: String,
        #[arg(long, value_delimiter = ',')]
        locations: Vec<String>,
        #[arg(long)]
        year_start: Option<i64>,
        #[arg(long)]
        year_end: Option<i64>,
    },
    /// get_rate: crude rate per 100,000 with its exact Poisson interval.
    Rate {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        lake: PathBuf,
        condition: String,
        #[arg(long)]
        year: i64,
        #[arg(long, value_delimiter = ',')]
        locations: Vec<String>,
    },
    /// Call any tool with JSON arguments, as the MCP server does.
    Tool {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        lake: PathBuf,
        name: String,
        #[arg(default_value = "{}")]
        args: String,
    },
}

fn lines(path: &PathBuf) -> Result<Vec<Value>, String> {
    let f = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    std::io::BufReader::new(f)
        .lines()
        .map_while(Result::ok)
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(&l).map_err(|e| e.to_string()))
        .collect()
}

fn harness() -> hdr_sqlguard::Catalogue {
    hdr_sqlguard::Catalogue::new(
        [
            ("deaths", &["state", "year", "cause", "deaths"][..]),
            ("pop", &["state", "year", "population"][..]),
            ("vax", &["state", "year", "rate"][..]),
        ],
        [("deaths", "pop")],
    )
}

fn engine(root: &Path, lake: &Path) -> Result<hdr_query::Engine, String> {
    let reg = hdr_registry::load_registry(root).map_err(|e| e.0)?;
    Ok(hdr_query::Engine::new(reg, lake.to_path_buf()))
}

fn print(v: &Value) {
    println!("{}", serde_json::to_string_pretty(v).unwrap_or_default());
}

fn run(cmd: Cmd) -> Result<bool, String> {
    match cmd {
        Cmd::Validate { root } => {
            let start = Instant::now();
            let each = hdr_registry::validate_each(&root);
            let mut ok = true;
            for (file, r) in &each {
                match r {
                    Ok(()) => println!("ok {file}"),
                    Err(e) => {
                        ok = false;
                        println!("FAIL {file}: {e}");
                    }
                }
            }
            if ok {
                if let Err(e) = hdr_registry::load_registry(&root) {
                    ok = false;
                    println!("FAIL registry: {e}");
                }
            }
            eprintln!(
                "{}",
                json!({"_elapsed_s": start.elapsed().as_secs_f64(), "_n": each.len()})
            );
            Ok(ok)
        }
        Cmd::GuardSql { jsonl, max_rows } => {
            let rows = lines(&jsonl)?;
            let cat = harness();
            let start = Instant::now();
            let out: Vec<Value> = rows
                .iter()
                .map(|r| {
                    let sql = r["sql"].as_str().unwrap_or("");
                    match hdr_sqlguard::guard_sql(sql, &cat, Some(max_rows)) {
                        Ok(q) => json!({"sql": sql, "accepted": true, "code": null, "limit": q.limit, "tables": q.tables}),
                        Err(e) => json!({"sql": sql, "accepted": false, "code": e.code, "limit": null, "tables": []}),
                    }
                })
                .collect();
            let elapsed = start.elapsed().as_secs_f64();
            for o in &out {
                println!("{o}");
            }
            eprintln!("{}", json!({"_elapsed_s": elapsed, "_n": rows.len()}));
            Ok(true)
        }
        Cmd::GuardFetch { jsonl, hosts } => {
            for r in lines(&jsonl)? {
                let v = if let Some(u) = r.get("url").and_then(Value::as_str) {
                    match hdr_store::validate_url(u, &hosts) {
                        Ok(_) => json!({"url": u, "ok": true, "code": null}),
                        Err(e) => json!({"url": u, "ok": false, "code": e.code}),
                    }
                } else {
                    let ip = r["ip"].as_str().unwrap_or("");
                    let public = ip
                        .parse::<std::net::IpAddr>()
                        .map(hdr_store::is_public_address)
                        .ok();
                    json!({"ip": ip, "public": public})
                };
                println!("{v}");
            }
            Ok(true)
        }
        Cmd::Stats { jsonl } => {
            let rows = lines(&jsonl)?;
            let start = Instant::now();
            let out: Vec<Value> = rows.iter().map(stats::call).collect();
            let elapsed = start.elapsed().as_secs_f64();
            for o in &out {
                println!("{o}");
            }
            eprintln!("{}", json!({"_elapsed_s": elapsed, "_n": rows.len()}));
            Ok(true)
        }
        Cmd::RefreshFromFixture {
            root,
            lake,
            dataset,
            file,
        } => {
            let reg = hdr_registry::load_registry(&root).map_err(|e| e.0)?;
            let ds = reg
                .get(&dataset)
                .ok_or_else(|| format!("no dataset {dataset}"))?;
            let bytes = std::fs::read(&file).map_err(|e| e.to_string())?;
            let m = hdr_store::snapshot::refresh_from_ndjson(
                &lake,
                ds,
                &ds.entry.source.api_url,
                &bytes,
                hdr_store::Utc::now(),
            )
            .map_err(|e| e.0)?;
            print(&serde_json::to_value(&m).map_err(|e| e.to_string())?);
            Ok(true)
        }
        Cmd::Refresh {
            root,
            lake,
            dataset,
            max_rows,
            min_interval_s,
            max_requests,
        } => {
            let reg = hdr_registry::load_registry(&root).map_err(|e| e.0)?;
            let ds = reg
                .get(&dataset)
                .ok_or_else(|| format!("no dataset {dataset}"))?;
            let m = refresh(&lake, ds, max_rows, min_interval_s, max_requests)?;
            print(&serde_json::to_value(&m).map_err(|e| e.to_string())?);
            Ok(true)
        }
        Cmd::Series {
            root,
            lake,
            condition,
            locations,
            year_start,
            year_end,
        } => {
            let e = engine(&root, &lake)?;
            let v = hdr_query::tools::call(
                &e,
                "get_series",
                &json!({"condition": condition, "locations": locations, "year_start": year_start, "year_end": year_end}),
            );
            print(&v);
            Ok(v.get("ok").is_some())
        }
        Cmd::Rate {
            root,
            lake,
            condition,
            year,
            locations,
        } => {
            let e = engine(&root, &lake)?;
            let v = hdr_query::tools::call(
                &e,
                "get_rate",
                &json!({"condition": condition, "year": year, "locations": locations}),
            );
            print(&v);
            Ok(v.get("ok").is_some())
        }
        Cmd::Tool {
            root,
            lake,
            name,
            args,
        } => {
            let e = engine(&root, &lake)?;
            let a: Value = serde_json::from_str(&args)
                .map_err(|e| format!("the arguments are not JSON: {e}"))?;
            let v = hdr_query::tools::call(&e, &name, &a);
            print(&v);
            Ok(v.get("ok").is_some())
        }
    }
}

/// crawl.refresh for a Socrata source: the licence must allow a copy (never a live-only or restricted source),
/// every page goes through the polite getter, and `--max-rows` marks the snapshot partial, as the original's does.
fn refresh(
    lake: &Path,
    ds: &hdr_registry::Dataset,
    max_rows: Option<u64>,
    min_interval_s: f64,
    max_requests: usize,
) -> Result<hdr_store::Manifest, String> {
    let e = &ds.entry;
    if !e.licence.redistribution || e.tier() != "public" {
        return Err(format!(
            "{} is read live only or kept privately ({}); this port never stores a copy of it",
            e.id, e.licence.id
        ));
    }
    if e.source.kind() != "socrata" {
        return Err(format!(
            "{} is a {} source; this port fetches Socrata sources only",
            e.id,
            e.source.kind()
        ));
    }
    if min_interval_s < 10.0 {
        return Err(
            "the pace can only be slowed: at least 10 seconds between two requests to a host"
                .into(),
        );
    }
    let hosts: Vec<String> = e.source.hosts().into_iter().map(String::from).collect();
    let mut getter = hdr_store::net::PoliteGetter::new(
        lake.to_path_buf(),
        &e.id,
        hosts,
        std::time::Duration::from_secs_f64(min_interval_s),
        max_requests,
    )
    .map_err(|e| e.message)?;
    let mut fields: Vec<String> = ds
        .contract
        .columns
        .iter()
        .map(|c| c.source_field.clone())
        .collect();
    fields.sort();
    fields.dedup();
    let page_size = e
        .source
        .socrata
        .as_ref()
        .and_then(|b| b.get("page_size"))
        .and_then(|v| v.as_u64())
        .unwrap_or(hdr_store::socrata::PAGE_SIZE);
    let pages =
        hdr_store::socrata::pages(&e.source.api_url, &mut getter, max_rows, &fields, page_size)?;
    eprintln!("{} requests sent", getter.requests);
    let digest = hdr_store::socrata::method_digest(e.source.socrata.as_ref());
    let fetches: Vec<hdr_store::RawFetch> = pages.iter().map(|p| p.fetch.clone()).collect();
    let records: Vec<_> = pages.into_iter().flat_map(|p| p.records).collect();
    hdr_store::snapshot::build_snapshot(lake, ds, &fetches, &records, max_rows.is_some(), &digest)
        .map_err(|e| e.0)
}

fn main() -> ExitCode {
    match run(Cli::parse().cmd) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("{e}");
            ExitCode::from(2)
        }
    }
}
