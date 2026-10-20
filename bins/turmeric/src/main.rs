//! `turmeric`: the single binary behind every Turmeric role (spec §4).
//!
//! Roles (`ingest`, `worker`, `api`, `migrate`, ...) are subcommands added as
//! each is built; until then the binary answers `--version` and `--help`.
#![warn(missing_docs)]

use clap::Parser;

/// Self-hosted product analytics and session intelligence (docs/spec.md).
#[derive(Parser)]
#[command(name = "turmeric", version, about)]
struct Cli {}

fn main() {
    let _cli = Cli::parse();
}
