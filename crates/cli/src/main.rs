use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::{Args, Parser, Subcommand, ValueEnum};
use dataslice_core::corr::CorrMethod;
use dataslice_core::profile::ProfileOptions;
use dataslice_core::provenance::{
    finalize_provenance, snapshot_inputs, write_manifest_for_snapshot, Provenance, RunSnapshot,
};
use serde::Serialize;

mod charts;
mod evidence;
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
enum SeverityArg {
    Low,
    Medium,
    High,
    Critical,
}

impl SeverityArg {
    fn into_core(self) -> dataslice_core::check::Severity {
        match self {
            SeverityArg::Low => dataslice_core::check::Severity::Low,
            SeverityArg::Medium => dataslice_core::check::Severity::Medium,
            SeverityArg::High => dataslice_core::check::Severity::High,
            SeverityArg::Critical => dataslice_core::check::Severity::Critical,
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

#[derive(Debug, Clone, Args, Default)]
struct ProvenanceArgs {
    /// Include SHA-256 provenance metadata (run ID, UTC timestamp, tool version, input hashes)
    #[arg(long)]
    provenance: bool,

    /// Write standalone JSON provenance manifest to this path (implies --provenance)
    #[arg(long)]
    manifest: Option<PathBuf>,
}

impl ProvenanceArgs {
    fn active(&self) -> bool {
        self.provenance || self.manifest.is_some()
    }
}

#[derive(Serialize)]
struct ReportWithProvenance<'a, T: Serialize> {
    #[serde(flatten)]
    report: &'a T,
    #[serde(skip_serializing_if = "Option::is_none")]
    provenance: Option<&'a Provenance>,
}

fn begin_snapshot(args: &ProvenanceArgs, inputs: &[(&str, &Path)]) -> Result<Option<RunSnapshot>> {
    if !args.active() {
        return Ok(None);
    }
    Ok(Some(snapshot_inputs(inputs)?))
}

fn finish_provenance(
    args: &ProvenanceArgs,
    command: &str,
    snapshot: Option<RunSnapshot>,
) -> Result<Option<Provenance>> {
    let Some(snap) = snapshot else {
        return Ok(None);
    };
    let prov = finalize_provenance(command, &snap)?;
    if let Some(ref mp) = args.manifest {
        write_manifest_for_snapshot(mp, &prov, &snap)?;
    }
    Ok(Some(prov))
}

fn serialize_json_with_provenance<T: Serialize>(
    report: &T,
    prov: Option<&Provenance>,
) -> Result<String> {
    let wrapped = ReportWithProvenance {
        report,
        provenance: prov,
    };
    Ok(serde_json::to_string_pretty(&wrapped)?)
}

/// Write bytes to stdout, swallowing `BrokenPipe` so CI exit codes always execute cleanly.
fn write_stdout_ignore_broken_pipe(bytes: &[u8]) -> Result<()> {
    let mut out = io::stdout();
    match out.write_all(bytes) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn parse_as_of_arg(s: &str) -> std::result::Result<i32, String> {
    dataslice_core::arrow_ext::parse_iso_date(s)
        .ok_or_else(|| format!("invalid --as-of date '{s}'; expected YYYY-MM-DD"))
}

fn should_fail_check(
    report: &dataslice_core::check::CheckReport,
    fail_on_severity: Option<SeverityArg>,
) -> bool {
    match fail_on_severity {
        Some(sev) => report.has_failure_at_or_above(sev.into_core()),
        None => !report.all_passed,
    }
}

fn emit_report<T: Serialize>(
    fmt: OutputFormat,
    report: &T,
    prov: Option<&Provenance>,
    render_md: impl FnOnce(&T) -> String,
    render_html: impl FnOnce(&T) -> String,
    render_table: impl FnOnce(&T) -> io::Result<()>,
) -> Result<()> {
    match fmt {
        OutputFormat::Json => {
            let mut s = serialize_json_with_provenance(report, prov)?;
            s.push('\n');
            write_stdout_ignore_broken_pipe(s.as_bytes())?;
        }
        OutputFormat::Md => {
            let mut s = render_md(report);
            if let Some(p) = prov {
                s.push_str(&markdown::provenance_md(p));
            }
            write_stdout_ignore_broken_pipe(s.as_bytes())?;
        }
        OutputFormat::Html => {
            let mut s = render_html(report);
            if let Some(p) = prov {
                s = html::append_provenance_html(s, p);
            }
            write_stdout_ignore_broken_pipe(s.as_bytes())?;
        }
        OutputFormat::Table => {
            let res = render_table(report).and_then(|()| {
                if let Some(p) = prov {
                    render::print_provenance(p)
                } else {
                    Ok(())
                }
            });
            match res {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::BrokenPipe => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(())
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

fn should_stream_pair(
    left: &Path,
    right: &Path,
    explicit_streaming: bool,
    threshold_mb: u64,
) -> bool {
    if explicit_streaming {
        return true;
    }
    if threshold_mb == 0 {
        return false;
    }
    let left_bytes = dataslice_core::io::estimate_numeric_memory_bytes(left).unwrap_or(0);
    let right_bytes = dataslice_core::io::estimate_numeric_memory_bytes(right).unwrap_or(0);
    left_bytes.saturating_add(right_bytes) >= threshold_mb.saturating_mul(1_024 * 1_024)
}

#[derive(Debug, Parser)]
#[command(
    name = "dataslice",
    version,
    about = "Fast CLI & TUI for triaging, join-checking, diffing, checking, verifying, and exploring Parquet, CSV, Arrow IPC, and JSONL datasets."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, clap::Subcommand)]
enum RulesCommand {
    /// Strictly validate a JSON ruleset without loading a dataset (CI-friendly exit code)
    Validate {
        /// Path to JSON rules file
        rules: PathBuf,
    },

    /// Infer a draft annotated ruleset from a baseline dataset (Parquet, CSV, Arrow IPC, or JSONL)
    Init {
        /// Path to baseline dataset file (Parquet, CSV, Arrow IPC, or JSONL)
        file: PathBuf,

        /// Output path for the generated draft JSON rules file
        #[arg(long)]
        out: PathBuf,
    },

    /// List available JSON rule-pack templates in a directory
    List {
        /// Directory containing JSON rule packs (defaults to ./rules or <exe_dir>/rules)
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Tail-aware column summary, sentinel hints, categoricals, and date coverage
    Profile {
        /// Path to dataset file (Parquet, CSV, Arrow IPC, or JSONL)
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

        #[command(flatten)]
        prov: ProvenanceArgs,
    },

    /// Interactive TUI dataset explorer with live histograms and tail quantiles
    Explore {
        /// Path to dataset file (Parquet, CSV, Arrow IPC, or JSONL)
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

        /// Force bounded-memory streaming quantiles/PSI/KS (t-digest) for numeric columns
        #[arg(long)]
        streaming: bool,

        /// Auto-enable streaming mode when combined left+right estimated numeric memory >= N MB (0 disables auto-streaming)
        #[arg(long, default_value_t = DEFAULT_STREAMING_THRESHOLD_MB)]
        streaming_threshold_mb: u64,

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

        #[command(flatten)]
        prov: ProvenanceArgs,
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

        #[command(flatten)]
        prov: ProvenanceArgs,
    },

    /// Print a terminal correlation heatmap for numeric columns
    Corr {
        /// Path to dataset file (Parquet, CSV, Arrow IPC, or JSONL)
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

        #[command(flatten)]
        prov: ProvenanceArgs,
    },

    /// Validate a dataset against declarative JSON quality rules (CI-friendly exit code)
    Check {
        /// Path to dataset file (Parquet, CSV, Arrow IPC, or JSONL)
        file: PathBuf,

        /// Path to JSON rules file
        #[arg(long)]
        rules: PathBuf,

        /// Reference date (YYYY-MM-DD) for max_age_days timeliness checks (defaults to UTC today)
        #[arg(long, value_parser = parse_as_of_arg)]
        as_of: Option<i32>,

        /// Minimum failed-rule severity that causes a non-zero exit code (default: fail on any)
        #[arg(long, value_enum)]
        fail_on_severity: Option<SeverityArg>,

        /// Launch interactive DQ pillar TUI explorer
        #[arg(long)]
        tui: bool,

        /// Output format (table, json, md, or html)
        #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
        format: OutputFormat,

        /// Shorthand for --format json
        #[arg(long)]
        json: bool,

        #[command(flatten)]
        prov: ProvenanceArgs,
    },

    /// Validate, draft, or list declarative JSON quality rulesets
    Rules {
        #[command(subcommand)]
        action: RulesCommand,
    },

    /// Generate a self-contained DQ evidence dossier (HTML, Markdown, JSON, and SHA-256 manifest)
    Evidence {
        /// Path to dataset file (Parquet, CSV, Arrow IPC, or JSONL)
        file: PathBuf,

        /// Path to JSON rules file
        #[arg(long)]
        rules: PathBuf,

        /// Output directory for report.html, report.md, report.json, and manifest.json
        #[arg(long)]
        out: PathBuf,

        /// Optional baseline dataset to include a drift/restatement diff section
        #[arg(long)]
        baseline: Option<PathBuf>,

        /// Optional primary key column for baseline restatement diff
        #[arg(long, requires = "baseline")]
        key: Option<String>,

        /// Optional lookup table to include a referential-integrity join-check section
        #[arg(long, requires = "on")]
        lookup: Option<PathBuf>,

        /// Join key column for --lookup referential-integrity check
        #[arg(long, requires = "lookup", value_parser = clap::builder::NonEmptyStringValueParser::new())]
        on: Option<String>,

        /// Fail with non-zero exit code if --lookup duplicate keys cause fan-out
        #[arg(long, requires = "lookup")]
        fail_on_fanout: bool,

        /// Include a numeric correlation matrix and top correlated pairs section
        #[arg(long)]
        corr: bool,

        /// Correlation method when --corr is enabled (pearson or spearman)
        #[arg(long, value_enum, default_value_t = CorrMethodArg::Pearson, requires = "corr")]
        corr_method: CorrMethodArg,

        /// Optional date column for date coverage and drift analysis
        #[arg(long)]
        date_col: Option<String>,

        /// Use bounded-memory streaming t-digest mode for numeric profiling and baseline diff
        #[arg(long)]
        streaming: bool,

        /// Auto-enable streaming mode when estimated numeric memory reaches this many MiB (0 disables)
        #[arg(long, default_value_t = DEFAULT_STREAMING_THRESHOLD_MB)]
        streaming_threshold_mb: u64,

        /// Reference date (YYYY-MM-DD) for max_age_days timeliness checks (defaults to UTC today)
        #[arg(long, value_parser = parse_as_of_arg)]
        as_of: Option<i32>,

        /// Minimum failed-rule severity that causes a non-zero exit code (default: fail on any)
        #[arg(long, value_enum)]
        fail_on_severity: Option<SeverityArg>,

        /// Launch interactive tabbed dossier TUI after writing the dossier files
        #[arg(long)]
        tui: bool,
    },

    /// Cryptographically verify SHA-256 checksums and file sizes in a provenance or evidence manifest
    Verify {
        /// Path to manifest.json (from --manifest or dataslice evidence)
        manifest: PathBuf,

        /// Optional base directory used to resolve relative paths recorded in the manifest
        #[arg(long)]
        base_dir: Option<PathBuf>,

        /// Verify only the manifest's `inputs` entries
        #[arg(long, conflicts_with = "outputs_only")]
        inputs_only: bool,

        /// Verify only the manifest's `outputs` entries (useful when raw data is archived separately)
        #[arg(long, conflicts_with = "inputs_only")]
        outputs_only: bool,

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
            prov,
        } => {
            let snap = begin_snapshot(&prov, &[("input", &file)])?;
            let use_streaming = should_stream(&file, streaming, streaming_threshold_mb);
            let report = dataslice_core::profile::profile_file_with_options(
                &file,
                &ProfileOptions {
                    date_col,
                    group_by,
                    streaming: use_streaming,
                },
            )?;
            let provenance = finish_provenance(&prov, "profile", snap)?;
            emit_report(
                format.resolve(json),
                &report,
                provenance.as_ref(),
                markdown::profile_md,
                html::profile_html,
                render::print_profile,
            )?;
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
            streaming,
            streaming_threshold_mb,
            fail_on_schema_change,
            fail_on_psi,
            tui: use_tui,
            format,
            json,
            prov,
        } => {
            if use_tui && prov.provenance && prov.manifest.is_none() {
                anyhow::bail!(
                    "--provenance is not supported in interactive --tui mode; use --manifest <PATH> to write a sidecar manifest"
                );
            }
            let use_streaming =
                should_stream_pair(&left, &right, streaming, streaming_threshold_mb);
            let snap = begin_snapshot(&prov, &[("left", &left), ("right", &right)])?;
            let report = dataslice_core::diff::diff_files_with_options(
                &left,
                &right,
                &dataslice_core::diff::DiffOptions {
                    key: key.as_deref(),
                    date_col: date_col.as_deref(),
                    streaming: use_streaming,
                },
            )?;
            let provenance = finish_provenance(&prov, "diff", snap)?;
            if use_tui {
                tui::run_diff_tui(&report)?;
            } else {
                emit_report(
                    format.resolve(json),
                    &report,
                    provenance.as_ref(),
                    markdown::diff_md,
                    html::diff_html,
                    render::print_diff,
                )?;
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
            prov,
        } => {
            let snap = begin_snapshot(&prov, &[("left", &left), ("right", &right)])?;
            let report = dataslice_core::join::check_join(&left, &right, &on, date_col.as_deref())?;
            let provenance = finish_provenance(&prov, "join-check", snap)?;
            emit_report(
                format.resolve(json),
                &report,
                provenance.as_ref(),
                markdown::join_md,
                html::join_html,
                render::print_join_check,
            )?;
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
            prov,
        } => {
            let snap = begin_snapshot(&prov, &[("input", &file)])?;
            let report =
                dataslice_core::corr::correlate_file_with_method(&file, top, method.into())?;
            let provenance = finish_provenance(&prov, "corr", snap)?;
            emit_report(
                format.resolve(json),
                &report,
                provenance.as_ref(),
                markdown::corr_md,
                html::corr_html,
                |r| render::print_corr(r, top.is_some()),
            )?;
        }
        Commands::Check {
            file,
            rules,
            as_of,
            fail_on_severity,
            tui: use_tui,
            format,
            json,
            prov,
        } => {
            if use_tui && prov.provenance && prov.manifest.is_none() {
                anyhow::bail!(
                    "--provenance is not supported in interactive --tui mode; use --manifest <PATH> to write a sidecar manifest"
                );
            }
            let snap = begin_snapshot(&prov, &[("input", &file), ("rules", &rules)])?;
            let ruleset = dataslice_core::check::load_rules(&rules)?;
            let report = dataslice_core::check::check_file_with_options(
                &file,
                &ruleset,
                &dataslice_core::check::CheckOptions { as_of },
            )?;
            let provenance = finish_provenance(&prov, "check", snap)?;
            if use_tui {
                tui::run_check_tui(&report)?;
            } else {
                emit_report(
                    format.resolve(json),
                    &report,
                    provenance.as_ref(),
                    markdown::check_md,
                    html::check_html,
                    render::print_check,
                )?;
            }
            if should_fail_check(&report, fail_on_severity) {
                std::process::exit(1);
            }
        }
        Commands::Rules { action } => match action {
            RulesCommand::Validate { rules } => {
                let ruleset = dataslice_core::check::load_rules(&rules)?;
                let name = fmt::non_empty(&ruleset.name).unwrap_or("(unnamed)");
                let summary = format!(
                    "Valid ruleset: {} ({} rule(s))\n",
                    fmt::sanitize_term(name),
                    ruleset.rules.len()
                );
                write_stdout_ignore_broken_pipe(summary.as_bytes())?;
            }
            RulesCommand::Init { file, out } => {
                if out.as_os_str().is_empty() {
                    anyhow::bail!("--out path must not be empty");
                }
                let snap = snapshot_inputs(&[("input", &file)])?;
                let ruleset = dataslice_core::check::infer_rules(&file)?;
                let mut json = serde_json::to_string_pretty(&ruleset)?;
                json.push('\n');
                dataslice_core::provenance::write_bytes_for_snapshot(&out, json.as_bytes(), &snap)?;
                let out_disp = fmt::sanitize_term(&out.display().to_string());
                let file_disp = fmt::sanitize_term(&file.display().to_string());
                let summary = format!(
                    "Draft ruleset written to {out_disp} ({} rule(s))\n  Next: review thresholds, then run:\n    dataslice rules validate {out_disp}\n    dataslice check {file_disp} --rules {out_disp}\n",
                    ruleset.rules.len()
                );
                write_stdout_ignore_broken_pipe(summary.as_bytes())?;
            }
            RulesCommand::List { dir, format, json } => {
                let target_dir = match dir {
                    Some(d) => d,
                    None => {
                        let cwd_rules = PathBuf::from("rules");
                        if cwd_rules.is_dir() {
                            cwd_rules
                        } else if let Some(exe_rules) = std::env::current_exe()
                            .ok()
                            .and_then(|p| p.parent().map(|d| d.join("rules")))
                            .filter(|d| d.is_dir())
                        {
                            exe_rules
                        } else {
                            cwd_rules
                        }
                    }
                };
                let report = dataslice_core::check::list_rule_packs(&target_dir)?;
                emit_report(
                    format.resolve(json),
                    &report,
                    None,
                    markdown::rules_list_md,
                    html::rules_list_html,
                    render::print_rules_list,
                )?;
            }
        },
        Commands::Evidence {
            file,
            rules,
            out,
            baseline,
            key,
            lookup,
            on,
            fail_on_fanout,
            corr,
            corr_method,
            date_col,
            streaming,
            streaming_threshold_mb,
            as_of,
            fail_on_severity,
            tui: use_tui,
        } => {
            if use_tui {
                tui::ensure_tty()?;
            }
            let use_streaming = match baseline.as_deref() {
                Some(b) => should_stream_pair(b, &file, streaming, streaming_threshold_mb),
                None => should_stream(&file, streaming, streaming_threshold_mb),
            };
            let outcome = evidence::run_evidence(&evidence::EvidenceArgs {
                file: &file,
                rules: &rules,
                out_dir: &out,
                baseline: baseline.as_deref(),
                key: key.as_deref(),
                lookup: lookup.as_deref(),
                on: on.as_deref(),
                corr,
                corr_method: corr_method.into(),
                date_col: date_col.as_deref(),
                streaming: use_streaming,
                as_of,
            })?;
            let out_disp = fmt::sanitize_term(&out.display().to_string());
            let summary = format!(
                "Evidence dossier written to {out_disp} ({} passed, {} failed)\n  - {}\n  - {}\n  - {}\n  - {}\n  {}\n",
                outcome.report.check.passed_count,
                outcome.report.check.failed_count,
                fmt::sanitize_term(&out.join("report.html").display().to_string()),
                fmt::sanitize_term(&out.join("report.md").display().to_string()),
                fmt::sanitize_term(&out.join("report.json").display().to_string()),
                fmt::sanitize_term(&out.join("manifest.json").display().to_string()),
                evidence::DISCLAIMER,
            );
            write_stdout_ignore_broken_pipe(summary.as_bytes())?;
            if use_tui {
                tui::run_evidence_tui(&outcome.report)?;
            }
            let mut failed = should_fail_check(&outcome.report.check, fail_on_severity);
            if let (true, Some((rows, pct))) = (fail_on_fanout, outcome.join_fanout) {
                eprintln!(
                    "FAIL: join fan-out detected in lookup check ({rows:+} rows | {pct:+.1}%)."
                );
                failed = true;
            }
            if failed {
                std::process::exit(1);
            }
        }
        Commands::Verify {
            manifest,
            base_dir,
            inputs_only,
            outputs_only,
            format,
            json,
        } => {
            use dataslice_core::provenance::{verify_manifest, VerifyOptions, VerifyScope};
            let scope = if inputs_only {
                VerifyScope::InputsOnly
            } else if outputs_only {
                VerifyScope::OutputsOnly
            } else {
                VerifyScope::All
            };
            let report = verify_manifest(&manifest, &VerifyOptions { base_dir, scope })?;
            emit_report(
                format.resolve(json),
                &report,
                None,
                markdown::verify_md,
                html::verify_html,
                render::print_verify,
            )?;
            if !report.all_verified {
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

#[cfg(test)]
mod tests {
    use super::*;
    use dataslice_core::provenance::FileProvenance;

    #[test]
    fn json_wrapper_preserves_field_order() {
        #[derive(Serialize)]
        struct Dummy {
            z_first: i32,
            a_second: i32,
        }
        let d = Dummy {
            z_first: 1,
            a_second: 2,
        };
        let prov = Provenance {
            run_id: "r1".to_string(),
            timestamp_utc: "2026-01-01T00:00:00Z".to_string(),
            tool_name: "dataslice".to_string(),
            tool_version: "0.1.1".to_string(),
            command: "profile".to_string(),
            inputs: vec![FileProvenance {
                role: "input".to_string(),
                path: "a.parquet".to_string(),
                format: "parquet".to_string(),
                size_bytes: 10,
                sha256: "abc".to_string(),
            }],
        };
        let out = serialize_json_with_provenance(&d, Some(&prov)).unwrap();
        let z_pos = out.find("\"z_first\"").unwrap();
        let a_pos = out.find("\"a_second\"").unwrap();
        let p_pos = out.find("\"provenance\"").unwrap();
        assert!(z_pos < a_pos && a_pos < p_pos);
    }

    #[test]
    fn parses_fail_on_severity_flag_and_rejects_invalid() {
        use dataslice_core::check::Severity;
        for (raw, expected) in [
            ("low", Severity::Low),
            ("medium", Severity::Medium),
            ("high", Severity::High),
            ("critical", Severity::Critical),
        ] {
            let cli = Cli::try_parse_from([
                "dataslice",
                "check",
                "data.parquet",
                "--rules",
                "rules.json",
                "--fail-on-severity",
                raw,
            ])
            .unwrap();
            match cli.command {
                Commands::Check {
                    fail_on_severity, ..
                } => {
                    assert_eq!(fail_on_severity.unwrap().into_core(), expected);
                }
                _ => panic!("expected Check command"),
            }
        }
        assert!(Cli::try_parse_from([
            "dataslice",
            "check",
            "data.parquet",
            "--rules",
            "rules.json",
            "--fail-on-severity",
            "blocker",
        ])
        .is_err());
    }

    #[test]
    fn should_fail_check_gates_by_severity() {
        use dataslice_core::check::{CheckReport, DqDimension, RuleResult, Severity};
        let report = CheckReport {
            path: "data.parquet".to_string(),
            ruleset_name: None,
            ruleset_version: None,
            ruleset_description: None,
            rows: 10,
            passed_count: 1,
            failed_count: 1,
            all_passed: false,
            dimensions: vec![],
            results: vec![
                RuleResult {
                    column: "id".to_string(),
                    check: "unique".to_string(),
                    dimension: DqDimension::Uniqueness,
                    severity: Severity::Critical,
                    rationale: None,
                    evaluated_rows: None,
                    passed: true,
                    detail: "ok".to_string(),
                    samples: vec![],
                },
                RuleResult {
                    column: "note".to_string(),
                    check: "max_null_pct <= 5.0%".to_string(),
                    dimension: DqDimension::Completeness,
                    severity: Severity::Medium,
                    rationale: None,
                    evaluated_rows: None,
                    passed: false,
                    detail: "10%".to_string(),
                    samples: vec![],
                },
            ],
        };
        assert!(should_fail_check(&report, None));
        assert!(should_fail_check(&report, Some(SeverityArg::Low)));
        assert!(should_fail_check(&report, Some(SeverityArg::Medium)));
        assert!(!should_fail_check(&report, Some(SeverityArg::High)));
        assert!(!should_fail_check(&report, Some(SeverityArg::Critical)));
    }

    #[test]
    fn evidence_cli_requires_baseline_for_key() {
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--key",
            "trade_id",
        ])
        .is_err());

        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--baseline",
            "base.parquet",
            "--key",
            "trade_id",
            "--streaming",
        ])
        .is_ok());

        // --streaming and --streaming-threshold-mb on `diff`
        let parsed = Cli::try_parse_from([
            "dataslice",
            "diff",
            "left.parquet",
            "right.parquet",
            "--streaming",
            "--streaming-threshold-mb",
            "128",
        ])
        .unwrap();
        match parsed.command {
            Commands::Diff {
                streaming,
                streaming_threshold_mb,
                ..
            } => {
                assert!(streaming);
                assert_eq!(streaming_threshold_mb, 128);
            }
            _ => panic!("expected Diff command"),
        }
        assert!(should_stream_pair(
            Path::new("nonexistent_a.parquet"),
            Path::new("nonexistent_b.parquet"),
            true,
            0
        ));
        assert!(!should_stream_pair(
            Path::new("nonexistent_a.parquet"),
            Path::new("nonexistent_b.parquet"),
            false,
            0
        ));

        // --lookup / --on / --fail-on-fanout pairings
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--lookup",
            "cp.parquet",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--on",
            "counterparty_id",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--fail-on-fanout",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--corr-method",
            "spearman",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--lookup",
            "cp.parquet",
            "--on",
            "",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--lookup",
            "cp.parquet",
            "--on",
            "counterparty_id",
            "--fail-on-fanout",
            "--corr",
            "--corr-method",
            "spearman",
        ])
        .is_ok());

        // --as-of validation on both check and evidence
        for sub in [
            vec!["dataslice", "check", "data.parquet", "--rules", "r.json"],
            vec![
                "dataslice",
                "evidence",
                "data.parquet",
                "--rules",
                "r.json",
                "--out",
                "d",
            ],
        ] {
            let mut ok = sub.clone();
            ok.extend(["--as-of", "2025-01-18"]);
            assert!(Cli::try_parse_from(ok).is_ok());

            for bad_date in ["2025-02-29", "-123-01-01", "not-a-date"] {
                let mut bad_owned: Vec<String> = sub.iter().map(|s| (*s).to_string()).collect();
                bad_owned.push(format!("--as-of={bad_date}"));
                assert!(Cli::try_parse_from(bad_owned).is_err());
            }
        }
    }

    #[test]
    fn parses_rules_subcommands() {
        assert!(Cli::try_parse_from(["dataslice", "rules", "validate", "rules.json"]).is_ok());
        assert!(Cli::try_parse_from(["dataslice", "rules", "list"]).is_ok());
        assert!(
            Cli::try_parse_from(["dataslice", "rules", "list", "--dir", "rules", "--json"]).is_ok()
        );
        assert!(Cli::try_parse_from([
            "dataslice",
            "rules",
            "init",
            "data.parquet",
            "--out",
            "draft.json"
        ])
        .is_ok());
        assert!(Cli::try_parse_from(["dataslice", "rules", "init", "data.parquet"]).is_err());
        assert!(Cli::try_parse_from(["dataslice", "verify", "manifest.json"]).is_ok());
        assert!(Cli::try_parse_from([
            "dataslice",
            "verify",
            "manifest.json",
            "--outputs-only",
            "--base-dir",
            "./dossier"
        ])
        .is_ok());
        assert!(Cli::try_parse_from([
            "dataslice",
            "check",
            "data.parquet",
            "--rules",
            "rules.json",
            "--tui",
            "--fail-on-severity",
            "high"
        ])
        .is_ok());
        assert!(Cli::try_parse_from([
            "dataslice",
            "evidence",
            "data.parquet",
            "--rules",
            "rules.json",
            "--out",
            "dossier",
            "--tui"
        ])
        .is_ok());
        assert!(Cli::try_parse_from([
            "dataslice",
            "verify",
            "manifest.json",
            "--inputs-only",
            "--outputs-only"
        ])
        .is_err());
    }
}
