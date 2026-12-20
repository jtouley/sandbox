//! `coffee`: the Rust port's command line.

mod parity;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "coffee", about = "A Rust port of the coffee catalog's core (a DEV environment).")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Answer parity inputs (one JSON object per line on stdin) for the bench.
    Parity {
        #[arg(value_enum)]
        kind: parity::Kind,
        /// Run the computation this many times and report the mean (for timing).
        #[arg(long, default_value_t = 1)]
        repeat: usize,
    },
}

fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Parity { kind, repeat } => parity::run(kind, repeat),
    }
}
