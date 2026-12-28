use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use dataslice_core::corr::CorrMethod;
use dataslice_core::profile::ProfileOptions;

mod fmt;
mod html;
mod markdown;
mod render;
mod tui;

const DEFAULT_STREAMING_THRESHOLD_MB: u64 = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    Table,
    Json,
    Md,
    Html,
}

impl OutputFormat {
    fn resolve(self, json_flag: bool) -> Self {
        if json_flag {
            Self::Json
        } else {
            self
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CorrMethodArg {
    Pearson,
    Spearman,
}

impl From<CorrMethodArg> for CorrMethod {
    fn from(arg: CorrMethodArg) -> Self {
        match arg {
            CorrMethodArg::Pearson => Self::Pearson,
            CorrMethodArg::Spearman => Self::Spearman,
        }
    }
}

fn should_stream(path: &Path, explicit_streaming: bool, threshold_mb: u64) -> bool {
    if explicit_streaming {
        return true;
    }
    if threshold_mb == 0 {
        return false;
    }
    dataslice_core::io::estimate_numeric_memory_bytes(path)
        .map(|bytes| bytes >= threshold_mb.saturating_mul(1_024 * 1_024))
        .unwrap_or(false)
}

#[derive(Debug, Parser)]
#[command(
    name = "dataslice",
    version,
    about = "Fast CLI & TUI for triaging, join-checking, diffing, checking, and exploring Parquet/CSV datasets."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Tail-aware column summary, sentinel hints, categoricals, and date coverage
    Profile {
        /// Path to Parquet or CSV file
        file: PathBuf,

        /// Optional date/timestamp column for coverage and gap analysis
        #[arg(long)]
        date_col: Option<String>,

        /// Optional categorical column to slice numeric stats by group
        #[arg(long)]
        group_by: Option<String>,

        /// Force bounded-memory streaming quantiles (t-digest)
        #[arg(long)]
        streaming: bool,

        /// Auto-enable streaming mode when file size >= N MB (0 disables auto-streaming)
        #[arg(long, default_value_t = DEFAULT_STREAMING_THRESHOLD_MB)]
        streaming_threshold_mb: u64,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,
    },

    /// Interactive TUI dataset explorer with live histograms and tail quantiles
    Explore {
        /// Path to Parquet or CSV file
        file: PathBuf,

        /// Optional date/timestamp column for coverage and gap analysis
        #[arg(long)]
        date_col: Option<String>,

        /// Force bounded-memory streaming quantiles (t-digest)
        #[arg(long)]
        streaming: bool,

        /// Auto-enable streaming mode when file size >= N MB (0 disables auto-streaming)
        #[arg(long, default_value_t = DEFAULT_STREAMING_THRESHOLD_MB)]
        streaming_threshold_mb: u64,
    },

    /// Compare two dataset versions for schema, distribution, category, and restatement drift
    Diff {
        /// Baseline dataset (v1)
        left: PathBuf,

        /// Updated dataset (v2)
        right: PathBuf,

        /// Optional primary key column to detect historical restatements
        #[arg(long)]
        key: Option<String>,

        /// Optional date/timestamp column for coverage drift
        #[arg(long)]
        date_col: Option<String>,

        /// Fail with non-zero exit code if schema changes
        #[arg(long)]
        fail_on_schema_change: bool,

        /// Fail with non-zero exit code if any column's PSI exceeds this threshold
        #[arg(long)]
        fail_on_psi: Option<f64>,

        /// Launch interactive TUI drift explorer
        #[arg(long)]
        tui: bool,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,
    },

    /// Diagnose join health (fan-out, orphan keys, dtype/whitespace mismatches)
    JoinCheck {
        /// Left dataset
        left: PathBuf,

        /// Right dataset
        right: PathBuf,

        /// Join key column name
        #[arg(long)]
        on: String,

        /// Optional date column to inspect window overlap
        #[arg(long)]
        date_col: Option<String>,

        /// Fail with non-zero exit code if duplicate keys cause fan-out
        #[arg(long)]
        fail_on_fanout: bool,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,
    },

    /// Print a terminal correlation heatmap for numeric columns
    Corr {
        /// Path to Parquet or CSV file
        file: PathBuf,

        /// Correlation method (pearson or spearman)
        #[arg(long, value_enum, default_value_t = CorrMethodArg::Pearson)]
        method: CorrMethodArg,

        /// Show only the top N strongest correlated pairs
        #[arg(long)]
        top: Option<usize>,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,
    },

    /// Validate a dataset against declarative JSON quality rules (CI-friendly exit code)
    Check {
        /// Path to Parquet or CSV file
        file: PathBuf,

        /// Path to JSON rules file
        #[arg(long)]
        rules: PathBuf,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,
    },

    /// Generate synthetic messy Parquet datasets for demos and benchmarks (no Python needed)
    Gen {
        /// Output directory for trades_v1.parquet, trades_v2.parquet, counterparties.parquet
        #[arg(long, default_value = "fixtures/sample")]
        out: PathBuf,

        /// Number of baseline rows in trades_v1
        #[arg(long, default_value_t = 50_000)]
        rows: usize,

        /// Deterministic PRNG seed
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
}

fn main() -> Result<()> {
    let res = run();
    if let Err(ref e) = res {
        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
            if io_err.kind() == std::io::ErrorKind::BrokenPipe {
                return Ok(());
            }
        }
    }
    res
}

fn run() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Profile {
            file,
            date_col,
            group_by,
            streaming,
            streaming_threshold_mb,
            format,
            json,
        } => {
            let use_streaming = should_stream(&file, streaming, streaming_threshold_mb);
            let report = dataslice_core::profile::profile_file_with_options(
                &file,
                &ProfileOptions {
                    date_col,
                    group_by,
                    streaming: use_streaming,
                },
            )?;
            match format.resolve(json) {
                OutputFormat::Json => {
                    writeln!(io::stdout(), "{}", serde_json::to_string_pretty(&report)?)?;
                }
                OutputFormat::Md => {
                    io::stdout().write_all(markdown::profile_md(&report).as_bytes())?
                }
                OutputFormat::Html => {
                    io::stdout().write_all(html::profile_html(&report).as_bytes())?
                }
                OutputFormat::Table => render::print_profile(&report),
            }
        }
        Commands::Explore {
            file,
            date_col,
            streaming,
            streaming_threshold_mb,
        } => {
            let use_streaming = should_stream(&file, streaming, streaming_threshold_mb);
            let report = dataslice_core::profile::profile_file_with_options(
                &file,
                &ProfileOptions {
                    date_col,
                    group_by: None,
                    streaming: use_streaming,
                },
            )?;
            tui::run_explore(&report)?;
        }
        Commands::Diff {
            left,
            right,
            key,
            date_col,
            fail_on_schema_change,
            fail_on_psi,
            tui: use_tui,
            format,
            json,
        } => {
            let report = dataslice_core::diff::diff_files(
                &left,
                &right,
                key.as_deref(),
                date_col.as_deref(),
            )?;
            if use_tui {
                tui::run_diff_tui(&report)?;
            } else {
                match format.resolve(json) {
                    OutputFormat::Json => {
                        writeln!(io::stdout(), "{}", serde_json::to_string_pretty(&report)?)?;
                    }
                    OutputFormat::Md => {
                        io::stdout().write_all(markdown::diff_md(&report).as_bytes())?
                    }
                    OutputFormat::Html => {
                        io::stdout().write_all(html::diff_html(&report).as_bytes())?
                    }
                    OutputFormat::Table => render::print_diff(&report),
                }
            }

            let mut failed = false;
            if fail_on_schema_change && report.schema_diff.has_changes {
                eprintln!("FAIL: schema changes detected.");
                failed = true;
            }
            if let Some(threshold) = fail_on_psi {
                if report.has_total_finite_loss() {
                    eprintln!(
                        "FAIL: one or more numeric columns lost all finite values (100% NULL/NaN/Inf)."
                    );
                    failed = true;
                }
                if let Some(max_psi) = report.max_psi() {
                    if max_psi > threshold {
                        eprintln!(
                            "FAIL: max PSI ({max_psi:.4}) exceeds threshold ({threshold:.4})."
                        );
                        failed = true;
                    }
                }
            }
            if failed {
                std::process::exit(1);
            }
        }
        Commands::JoinCheck {
            left,
            right,
            on,
            date_col,
            fail_on_fanout,
            format,
            json,
        } => {
            let report = dataslice_core::join::check_join(&left, &right, &on, date_col.as_deref())?;
            match format.resolve(json) {
                OutputFormat::Json => {
                    writeln!(io::stdout(), "{}", serde_json::to_string_pretty(&report)?)?;
                }
                OutputFormat::Md => {
                    io::stdout().write_all(markdown::join_md(&report).as_bytes())?
                }
                OutputFormat::Html => {
                    io::stdout().write_all(html::join_html(&report).as_bytes())?
                }
                OutputFormat::Table => render::print_join_check(&report),
            }
            if fail_on_fanout && report.has_fanout {
                eprintln!(
                    "FAIL: join fan-out detected ({:+} rows | {:+.1}%).",
                    report.fanout_rows, report.fanout_pct
                );
                std::process::exit(1);
            }
        }
        Commands::Corr {
            file,
            method,
            top,
            format,
            json,
        } => {
            let report =
                dataslice_core::corr::correlate_file_with_method(&file, top, method.into())?;
            match format.resolve(json) {
                OutputFormat::Json => {
                    writeln!(io::stdout(), "{}", serde_json::to_string_pretty(&report)?)?;
                }
                OutputFormat::Md => {
                    io::stdout().write_all(markdown::corr_md(&report).as_bytes())?
                }
                OutputFormat::Html => {
                    io::stdout().write_all(html::corr_html(&report).as_bytes())?
                }
                OutputFormat::Table => render::print_corr(&report, top.is_some()),
            }
        }
        Commands::Check {
            file,
            rules,
            format,
            json,
        } => {
            let ruleset = dataslice_core::check::load_rules(&rules)?;
            let report = dataslice_core::check::check_file(&file, &ruleset)?;
            match format.resolve(json) {
                OutputFormat::Json => {
                    writeln!(io::stdout(), "{}", serde_json::to_string_pretty(&report)?)?;
                }
                OutputFormat::Md => {
                    io::stdout().write_all(markdown::check_md(&report).as_bytes())?
                }
                OutputFormat::Html => {
                    io::stdout().write_all(html::check_html(&report).as_bytes())?
                }
                OutputFormat::Table => render::print_check(&report),
            }
            if !report.all_passed {
                std::process::exit(1);
            }
        }
        Commands::Gen { out, rows, seed } => {
            let report = dataslice_core::gen::generate_sample_datasets(&out, rows, seed)?;
            println!(
                "Generated synthetic datasets in {} ({} baseline rows, {} v2 rows, {} counterparties):",
                report.out_dir, report.baseline_rows, report.v2_rows, report.counterparties_rows
            );
            for f in &report.files {
                println!("  - {f}");
            }
        }
    }

    Ok(())
}
