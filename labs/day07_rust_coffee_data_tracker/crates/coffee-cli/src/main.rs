//! `coffee`: the Rust port's command line.

mod crawl;
mod ingest;
mod parity;
mod weekly;

use std::io::{BufRead, Write};
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use coffee_core::{classify, extract};
use coffee_lake::Lake;
use serde_json::{json, Value};

#[derive(Parser)]
#[command(name = "coffee", about = "A Rust port of the coffee catalog's core (a DEV environment).")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Classify products, one JSON object per line ({title, product_type, tags, body}) from a file or stdin.
    Classify { file: Option<PathBuf> },
    /// Read stored store payloads (<dir>/<run_date>/<roaster_id>__<platform>.json) into the local lake.
    Ingest {
        #[arg(long, default_value = "fixtures/stores")]
        fixtures: PathBuf,
        #[arg(long, default_value = "data/lake")]
        lake: PathBuf,
    },
    /// The local lake.
    Lake {
        #[command(subcommand)]
        cmd: LakeCmd,
    },
    /// Build the marts (roasters, coffees, price events) from the lake and export them as JSON.
    Weekly {
        #[arg(long, default_value = "data/lake")]
        lake: PathBuf,
        #[arg(long, default_value = "data/marts")]
        out: PathBuf,
    },
    /// One polite live pass over at most 5 roasters (Shopify and WooCommerce catalog endpoints only).
    Crawl {
        #[arg(long)]
        roasters: PathBuf,
        #[arg(long)]
        shared_hosts: Option<PathBuf>,
        #[arg(long, default_value_t = 5)]
        count: usize,
        #[arg(long, default_value_t = 200)]
        max_requests: usize,
        #[arg(long, default_value = "rust-dev-live-1")]
        salt: String,
        #[arg(long, default_value = "live/requests.jsonl")]
        log: PathBuf,
        #[arg(long, default_value = "live/results.json")]
        out: PathBuf,
        #[arg(long, default_value = "live/lake")]
        lake: PathBuf,
        /// Go through the session's HTTPS_PROXY (CONNECT).
        #[arg(long)]
        via_proxy: bool,
        /// Print the roasters that would be crawled, and send nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Answer parity inputs (one JSON object per line on stdin) for the bench.
    Parity {
        #[arg(value_enum)]
        kind: parity::Kind,
        /// Run the computation this many times and report the mean (for timing).
        #[arg(long, default_value_t = 1)]
        repeat: usize,
    },
}

#[derive(Subcommand)]
enum LakeCmd {
    /// Every file, with its table and row count.
    Ls {
        #[arg(long, default_value = "data/lake")]
        lake: PathBuf,
    },
}

fn classify_lines(file: Option<PathBuf>) -> Result<()> {
    let reader: Box<dyn BufRead> = match file {
        Some(f) => Box::new(std::io::BufReader::new(std::fs::File::open(&f).with_context(|| f.display().to_string())?)),
        None => Box::new(std::io::stdin().lock()),
    };
    let mut out = std::io::stdout().lock();
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let v: Value = serde_json::from_str(&line)?;
        let item = parity::item_of(&v);
        let d = classify::decision(&item);
        let e = extract::rules(&item);
        let answer = json!({
            "title": item.title, "is_coffee": d.is_coffee(), "reason": d.reason(),
            "origin_country": e.origin_country, "process": e.process, "roast_level": e.roast_level,
        });
        writeln!(out, "{answer}")?;
    }
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Classify { file } => classify_lines(file),
        Cmd::Ingest { fixtures, lake } => ingest::run(&fixtures, &Lake::local(lake)?),
        Cmd::Lake { cmd: LakeCmd::Ls { lake } } => {
            for f in Lake::local(lake)?.ls()? {
                println!("{:12} {:>6} rows {:>8} B  {}", f.table, f.rows, f.bytes, f.path);
            }
            Ok(())
        }
        Cmd::Weekly { lake, out } => weekly::run(&Lake::local(lake)?, &out),
        Cmd::Crawl { roasters, shared_hosts, count, max_requests, salt, log, out, lake, via_proxy, dry_run } => {
            crawl::run(&crawl::Options {
                roasters_csv: roasters,
                shared_hosts_csv: shared_hosts,
                count,
                max_requests,
                salt,
                log,
                out,
                lake,
                via_proxy,
                dry_run,
            })
        }
        Cmd::Parity { kind, repeat } => parity::run(kind, repeat),
    }
}
