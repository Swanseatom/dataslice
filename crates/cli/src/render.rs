use std::io::{self, IsTerminal, Write};

use crate::fmt::{detail_has_inline_samples, fmt_num, fmt_version, non_empty, sanitize_term};
use comfy_table::{presets::UTF8_FULL_CONDENSED, Cell, Color, ContentArrangement, Table};
use dataslice_core::check::{CheckReport, RulesListReport};
use dataslice_core::corr::CorrReport;
use dataslice_core::diff::DiffReport;
use dataslice_core::join::JoinCheckReport;
use dataslice_core::profile::{ColumnKind, ColumnProfile, ProfileReport};
use dataslice_core::provenance::{Provenance, VerifyReport, VerifyStatus};
use owo_colors::OwoColorize;

fn use_color() -> bool {
    std::env::var_os("NO_COLOR").is_none() && std::io::stdout().is_terminal()
}

fn fmt_summary(col: &ColumnProfile) -> String {
    match col.kind {
        ColumnKind::Numeric => {
            if let Some(n) = &col.numeric {
                format!(
                    "mean {}  std {}  p50 {}  min {}  max {}",
                    fmt_num(n.mean),
                    fmt_num(n.std),
                    fmt_num(n.p50),
                    fmt_num(n.min),
                    fmt_num(n.max),
                )
            } else {
                "-".to_string()
            }
        }
        ColumnKind::Categorical | ColumnKind::Boolean => {
            if let Some(c) = &col.categorical {
                let cap = if c.distinct_capped { "+" } else { "" };
                let top = c
                    .top_values
                    .iter()
                    .take(3)
                    .map(|t| format!("{:?} ({:.1}%)", t.value, t.pct))
                    .collect::<Vec<_>>()
                    .join(", ");
                if top.is_empty() {
                    format!("{}{} distinct", c.distinct_count, cap)
                } else {
                    format!("{}{} distinct  top: {}", c.distinct_count, cap, top)
                }
            } else {
                "-".to_string()
            }
        }
        ColumnKind::Temporal => {
            if let Some(t) = &col.temporal {
                format!(
                    "{} -> {} ({} distinct days)",
                    t.min_date.as_deref().unwrap_or("-"),
                    t.max_date.as_deref().unwrap_or("-"),
                    t.distinct_days
                )
            } else {
                "-".to_string()
            }
        }
        ColumnKind::Other => "-".to_string(),
    }
}

pub fn print_profile(report: &ProfileReport) -> io::Result<()> {
    let mut out = io::stdout();
    let mode_tag = if report.streaming {
        " | streaming t-digest"
    } else {
        ""
    };
    writeln!(
        out,
        "{} {}  [{} | {} rows | {} cols{}]",
        "dataslice profile".bold().cyan(),
        report.path.bold(),
        report.format,
        report.rows,
        report.columns,
        mode_tag,
    )?;
    writeln!(out)?;

    // Overview table
    let mut overview = Table::new();
    overview
        .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_header(vec!["Column", "Type", "Nulls", "Summary"]);

    for col in &report.column_profiles {
        let null_str = if col.null_count == 0 {
            "0".to_string()
        } else {
            format!("{} ({:.1}%)", col.null_count, col.null_pct)
        };
        let null_cell = if col.null_pct >= 5.0 {
            Cell::new(null_str).fg(Color::Yellow)
        } else {
            Cell::new(null_str)
        };
        overview.add_row(vec![
            Cell::new(&col.name),
            Cell::new(&col.dtype),
            null_cell,
            Cell::new(fmt_summary(col)),
        ]);
    }
    writeln!(out, "{overview}")?;

    // Numeric tail stats table
    let numeric_cols: Vec<_> = report
        .column_profiles
        .iter()
        .filter_map(|c| c.numeric.as_ref().map(|n| (&c.name, n)))
        .collect();

    if !numeric_cols.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "Numeric Tail Stats".bold())?;
        let mut tails = Table::new();
        tails
            .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(vec![
                "Column", "p0.1", "p1", "p5", "p50", "p95", "p99", "p99.9", "ES95↓", "ES99↓",
                "Skew", "ExKurt",
            ]);

        for (name, n) in numeric_cols {
            tails.add_row(vec![
                Cell::new(name),
                Cell::new(fmt_num(n.p0_1)),
                Cell::new(fmt_num(n.p1)),
                Cell::new(fmt_num(n.p5)),
                Cell::new(fmt_num(n.p50)),
                Cell::new(fmt_num(n.p95)),
                Cell::new(fmt_num(n.p99)),
                Cell::new(fmt_num(n.p99_9)),
                Cell::new(fmt_num(n.es_95_low)),
                Cell::new(fmt_num(n.es_99_low)),
                Cell::new(fmt_num(n.skewness)),
                Cell::new(fmt_num(n.excess_kurtosis)),
            ]);
        }
        writeln!(out, "{tails}")?;
    }

    // Optional date coverage section
    if let Some(dc) = &report.date_coverage {
        writeln!(out)?;
        writeln!(out, "{}", "Date Coverage".bold())?;
        writeln!(
            out,
            "  {}  {} -> {}  ({} distinct / {} span days, {} missing calendar, {} missing weekdays)",
            dc.column.bold(),
            dc.summary.min_date.as_deref().unwrap_or("-"),
            dc.summary.max_date.as_deref().unwrap_or("-"),
            dc.summary.distinct_days,
            dc.summary.span_days.unwrap_or(0),
            dc.summary.missing_days.unwrap_or(0),
            dc.summary.missing_weekdays.unwrap_or(0),
        )?;
    }

    // Warnings section
    let warnings: Vec<_> = report
        .column_profiles
        .iter()
        .filter(|c| !c.warnings.is_empty())
        .collect();
    if !warnings.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "Warnings".bold().yellow())?;
        for col in warnings {
            for w in &col.warnings {
                writeln!(out, "  {} {}: {}", "!".yellow(), col.name.bold(), w)?;
            }
        }
    }

    // Optional group-by breakdown
    if let Some(grouped) = &report.grouped {
        writeln!(out)?;
        writeln!(
            out,
            "{} (by {}{})",
            "Grouped Breakdown".bold(),
            grouped.column.bold(),
            if grouped.capped { ", capped" } else { "" }
        )?;
        let mut table = Table::new();
        table
            .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(vec![
                "Group", "Rows", "Column", "Nulls", "Mean", "p50", "p99", "ES99↓",
            ]);
        for g in grouped.groups.iter().take(25) {
            for (ci, cs) in g.columns.iter().enumerate() {
                table.add_row(vec![
                    Cell::new(if ci == 0 { g.group.as_str() } else { "" }),
                    Cell::new(if ci == 0 {
                        g.rows.to_string()
                    } else {
                        String::new()
                    }),
                    Cell::new(&cs.column),
                    Cell::new(if cs.null_count == 0 {
                        "0".to_string()
                    } else {
                        format!("{} ({:.1}%)", cs.null_count, cs.null_pct)
                    }),
                    Cell::new(fmt_num(cs.mean)),
                    Cell::new(fmt_num(cs.p50)),
                    Cell::new(fmt_num(cs.p99)),
                    Cell::new(fmt_num(cs.es_99_low)),
                ]);
            }
        }
        writeln!(out, "{table}")?;
    }
    Ok(())
}

pub fn print_diff(report: &DiffReport) -> io::Result<()> {
    let mut out = io::stdout();
    let mode_tag = if report.streaming { " [streaming]" } else { "" };
    writeln!(
        out,
        "{} {} -> {}{}",
        "dataslice diff".bold().cyan(),
        report.left_path.bold(),
        report.right_path.bold(),
        mode_tag.dimmed(),
    )?;
    writeln!(
        out,
        "  rows: {} -> {} ({:+} | {:+.1}%)",
        report.left_rows, report.right_rows, report.row_delta, report.row_delta_pct,
    )?;

    // Schema diff
    writeln!(out)?;
    writeln!(out, "{}", "Schema Diff".bold())?;
    if !report.schema_diff.has_changes {
        writeln!(out, "  {}", "No schema changes.".green())?;
    } else {
        for c in &report.schema_diff.added_columns {
            writeln!(
                out,
                "  {} added   {} ({})",
                "+".green(),
                c.name.bold(),
                c.dtype
            )?;
        }
        for c in &report.schema_diff.removed_columns {
            writeln!(
                out,
                "  {} removed {} ({})",
                "-".red(),
                c.name.bold(),
                c.dtype
            )?;
        }
        for tc in &report.schema_diff.type_changes {
            writeln!(
                out,
                "  {} retyped {} ({} -> {})",
                "~".yellow(),
                tc.name.bold(),
                tc.left_dtype,
                tc.right_dtype
            )?;
        }
    }

    // Numeric drift table
    if !report.numeric_drifts.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "Numeric Drift".bold())?;
        let mut table = Table::new();
        table
            .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(vec![
                "Column",
                "Null Δ",
                "p50 (L -> R)",
                "p99 (L -> R)",
                "PSI",
                "KS",
                "Flags",
            ]);

        for d in &report.numeric_drifts {
            let psi_val = d.psi.unwrap_or(0.0);
            let psi_cell = if psi_val >= 0.25 {
                Cell::new(fmt_num(d.psi)).fg(Color::Red)
            } else if psi_val >= 0.1 {
                Cell::new(fmt_num(d.psi)).fg(Color::Yellow)
            } else {
                Cell::new(fmt_num(d.psi))
            };
            let null_cell = if d.null_pct_delta.abs() >= 1.0 {
                Cell::new(format!("{:+.1}pp", d.null_pct_delta)).fg(Color::Yellow)
            } else {
                Cell::new(format!("{:+.1}pp", d.null_pct_delta))
            };
            let flags = if d.flags.is_empty() {
                "-".to_string()
            } else {
                d.flags.join(", ")
            };
            table.add_row(vec![
                Cell::new(&d.column),
                null_cell,
                Cell::new(format!(
                    "{} -> {}",
                    fmt_num(d.left_p50),
                    fmt_num(d.right_p50)
                )),
                Cell::new(format!(
                    "{} -> {}",
                    fmt_num(d.left_p99),
                    fmt_num(d.right_p99)
                )),
                psi_cell,
                Cell::new(fmt_num(d.ks)),
                Cell::new(flags),
            ]);
        }
        writeln!(out, "{table}")?;
    }

    // Category drift table
    if !report.category_drifts.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "Category Drift".bold())?;
        let mut table = Table::new();
        table
            .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(vec!["Column", "Distinct", "Added", "Removed", "Max Δ"]);

        for c in &report.category_drifts {
            let added = if c.added_labels.is_empty() {
                "-".to_string()
            } else {
                c.added_labels
                    .iter()
                    .take(3)
                    .map(|s| format!("{s:?}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let removed = if c.removed_labels.is_empty() {
                "-".to_string()
            } else {
                c.removed_labels
                    .iter()
                    .take(3)
                    .map(|s| format!("{s:?}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            table.add_row(vec![
                Cell::new(&c.column),
                Cell::new(format!("{} -> {}", c.left_distinct, c.right_distinct)),
                Cell::new(added),
                Cell::new(removed),
                Cell::new(format!("{:.1}pp", c.max_share_delta_pct)),
            ]);
        }
        writeln!(out, "{table}")?;
    }

    // Date coverage diff
    if let Some(dc) = &report.date_coverage_diff {
        writeln!(out)?;
        writeln!(out, "{}", "Date Coverage Diff".bold())?;
        writeln!(
            out,
            "  {}  [{} -> {}]  =>  [{} -> {}]  (+{} / -{} distinct days)",
            dc.column.bold(),
            dc.left_min.as_deref().unwrap_or("-"),
            dc.left_max.as_deref().unwrap_or("-"),
            dc.right_min.as_deref().unwrap_or("-"),
            dc.right_max.as_deref().unwrap_or("-"),
            dc.added_days,
            dc.removed_days,
        )?;
    }

    // Restatements
    if let Some(r) = &report.restatements {
        writeln!(out)?;
        writeln!(out, "{}", "Historical Restatements".bold())?;
        writeln!(
            out,
            "  key={}  overlap={}  left_only={}  right_only={}  changed={} ({:.1}%)",
            r.key_column.bold(),
            r.overlapping_keys,
            r.left_only_keys,
            r.right_only_keys,
            r.changed_keys,
            r.changed_pct,
        )?;
        if r.duplicate_left_keys > 0 || r.duplicate_right_keys > 0 {
            writeln!(
                out,
                "  {} duplicate keys ignored (left: {}, right: {}) — restatement results may be order-dependent",
                "!".yellow(),
                r.duplicate_left_keys,
                r.duplicate_right_keys
            )?;
        }
        if !r.column_changes.is_empty() {
            let mut table = Table::new();
            table
                .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
                .set_content_arrangement(ContentArrangement::Dynamic)
                .set_header(vec!["Column", "Changed Rows", "Changed %"]);
            for cc in &r.column_changes {
                table.add_row(vec![
                    Cell::new(&cc.column),
                    Cell::new(cc.changed_rows),
                    Cell::new(format!("{:.1}%", cc.changed_pct)),
                ]);
            }
            writeln!(out, "{table}")?;
        }
    }
    Ok(())
}

pub fn print_join_check(report: &JoinCheckReport) -> io::Result<()> {
    let mut out = io::stdout();
    writeln!(
        out,
        "{} {}  ⋈  {}  [on={}]",
        "dataslice join-check".bold().cyan(),
        report.left_path.bold(),
        report.right_path.bold(),
        report.on.bold(),
    )?;
    if report.dtype_mismatch {
        writeln!(
            out,
            "  {} dtype mismatch: {} vs {}",
            "!".yellow(),
            report.left.dtype.red(),
            report.right.dtype.red()
        )?;
    } else {
        writeln!(out, "  key dtype: {} (matched)", report.left.dtype.green())?;
    }

    writeln!(out)?;
    let mut table = Table::new();
    table
        .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_header(vec![
            "Side",
            "Rows",
            "Distinct",
            "Null Keys",
            "Whitespace",
            "Dup Keys",
            "Max Mult",
        ]);
    table.add_row(vec![
        Cell::new("left"),
        Cell::new(report.left.total_rows),
        Cell::new(report.left.distinct_keys),
        Cell::new(report.left.null_keys),
        Cell::new(report.left.whitespace_keys),
        Cell::new(report.left.duplicate_distinct_keys),
        Cell::new(report.left.max_multiplicity),
    ]);
    table.add_row(vec![
        Cell::new("right"),
        Cell::new(report.right.total_rows),
        Cell::new(report.right.distinct_keys),
        Cell::new(report.right.null_keys),
        Cell::new(report.right.whitespace_keys),
        if report.right.duplicate_distinct_keys > 0 {
            Cell::new(report.right.duplicate_distinct_keys).fg(Color::Yellow)
        } else {
            Cell::new(report.right.duplicate_distinct_keys)
        },
        if report.right.max_multiplicity > 1 {
            Cell::new(report.right.max_multiplicity).fg(Color::Yellow)
        } else {
            Cell::new(report.right.max_multiplicity)
        },
    ]);
    writeln!(out, "{table}")?;

    writeln!(out)?;
    writeln!(out, "{}", "Left-Join Forecast".bold())?;
    writeln!(
        out,
        "  match rate: {:.1}% ({} / {} non-null left rows)",
        report.matched_left_row_pct, report.matched_left_rows, report.left.non_null_keys,
    )?;
    writeln!(
        out,
        "  orphan keys: {} distinct missing in right{}",
        report.unmatched_left_distinct_keys,
        if report.sample_orphan_keys.is_empty() {
            String::new()
        } else {
            format!("  (sample: {})", report.sample_orphan_keys.join(", "))
        }
    )?;
    let fanout_line = format!(
        "  est. rows: {}  (fan-out: {:+} | {:+.1}%)",
        report.estimated_left_join_rows, report.fanout_rows, report.fanout_pct
    );
    if report.has_fanout {
        writeln!(out, "{}", fanout_line.yellow())?;
    } else {
        writeln!(out, "{fanout_line}")?;
    }

    if let Some(ov) = &report.date_overlap {
        writeln!(out)?;
        writeln!(out, "{}", "Date Window Overlap".bold())?;
        writeln!(
            out,
            "  {}  left [{} -> {}]  right [{} -> {}]  ({} overlapping days)",
            ov.column.bold(),
            ov.left_min.as_deref().unwrap_or("-"),
            ov.left_max.as_deref().unwrap_or("-"),
            ov.right_min.as_deref().unwrap_or("-"),
            ov.right_max.as_deref().unwrap_or("-"),
            ov.overlap_days,
        )?;
    }

    if !report.warnings.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "Warnings".bold().yellow())?;
        for w in &report.warnings {
            writeln!(out, "  {} {}", "!".yellow(), w)?;
        }
    }
    Ok(())
}

/// Map correlation `r ∈ [-1, 1]` to a 24-bit ANSI RGB diverging palette:
/// deep blue (-1) -> neutral charcoal (0) -> warm coral/red (+1).
fn corr_rgb(r: f64) -> (u8, u8, u8) {
    let r = r.clamp(-1.0, 1.0);
    if r >= 0.0 {
        let t = r;
        let red = (48.0 + t * (229.0 - 48.0)) as u8;
        let green = (52.0 + t * (67.0 - 52.0)) as u8;
        let blue = (60.0 + t * (67.0 - 60.0)) as u8;
        (red, green, blue)
    } else {
        let t = -r;
        let red = (48.0 + t * (59.0 - 48.0)) as u8;
        let green = (52.0 + t * (130.0 - 52.0)) as u8;
        let blue = (60.0 + t * (246.0 - 60.0)) as u8;
        (red, green, blue)
    }
}

fn short_label(name: &str, width: usize) -> String {
    if name.chars().count() <= width {
        format!("{name:>width$}")
    } else {
        let truncated: String = name.chars().take(width.saturating_sub(1)).collect();
        format!("{truncated}…")
    }
}

pub fn print_corr(report: &CorrReport, show_top_only: bool) -> io::Result<()> {
    let mut out = io::stdout();
    writeln!(
        out,
        "{} {}  [{} | {} rows | {} numeric cols]",
        "dataslice corr".bold().cyan(),
        report.path.bold(),
        report.method.as_str(),
        report.rows,
        report.columns.len(),
    )?;

    if report.columns.is_empty() {
        writeln!(out, "  No numeric columns found.")?;
        return Ok(());
    }

    if !show_top_only {
        writeln!(out)?;
        let label_w = report
            .columns
            .iter()
            .map(|c| c.chars().count())
            .max()
            .unwrap_or(8)
            .min(16);
        let cell_w = 7;

        // Column header row
        write!(out, "{:width$} ", "", width = label_w)?;
        for col in &report.columns {
            write!(out, " {:^w$}", short_label(col, cell_w).trim(), w = cell_w)?;
        }
        writeln!(out)?;

        // Matrix rows (24-bit ANSI heatmap when stdout is a TTY and NO_COLOR is unset)
        let color = use_color();
        for (i, row_name) in report.columns.iter().enumerate() {
            if color {
                write!(out, "{} ", short_label(row_name, label_w).bold())?;
            } else {
                write!(out, "{} ", short_label(row_name, label_w))?;
            }
            for cell in report.matrix[i].iter().take(report.columns.len()) {
                match *cell {
                    Some(v) => {
                        let txt = format!("{v:+.2}");
                        if color {
                            let (cr, cg, cb) = corr_rgb(v);
                            write!(
                                out,
                                " \x1b[48;2;{cr};{cg};{cb}m\x1b[38;2;255;255;255m {txt:>5} \x1b[0m"
                            )?;
                        } else {
                            write!(out, "  {txt:>5} ")?;
                        }
                    }
                    None => {
                        write!(out, " {:^w$}", "-", w = cell_w)?;
                    }
                }
            }
            writeln!(out)?;
        }
        if color {
            writeln!(out)?;
            writeln!(
                out,
                "  scale: \x1b[48;2;59;130;246m  -1.0 \x1b[0m \x1b[48;2;48;52;60m  0.0  \x1b[0m \x1b[48;2;229;67;67m  +1.0 \x1b[0m"
            )?;
        }
    }

    if !report.top_pairs.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "Top Correlated Pairs".bold())?;
        let mut table = Table::new();
        let stat_header = match report.method {
            dataslice_core::corr::CorrMethod::Pearson => "Pearson r",
            dataslice_core::corr::CorrMethod::Spearman => "Spearman ρ",
        };
        table
            .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(vec!["Column A", "Column B", stat_header, "n"]);
        for pair in &report.top_pairs {
            table.add_row(vec![
                Cell::new(&pair.col_a),
                Cell::new(&pair.col_b),
                Cell::new(format!("{:+.4}", pair.r)),
                Cell::new(pair.n),
            ]);
        }
        writeln!(out, "{table}")?;
    }
    Ok(())
}

pub fn print_provenance(prov: &Provenance) -> io::Result<()> {
    let mut out = io::stdout();
    writeln!(out)?;
    writeln!(out, "{}", "Provenance".bold().cyan())?;
    writeln!(
        out,
        "  run_id: {}  |  time: {}  |  tool: {} v{}  |  cmd: {}",
        prov.run_id, prov.timestamp_utc, prov.tool_name, prov.tool_version, prov.command
    )?;
    for input in &prov.inputs {
        writeln!(
            out,
            "  {}  {}  ({} | {} bytes)  sha256:{}",
            input.role.bold(),
            input.path,
            input.format,
            input.size_bytes,
            input.sha256
        )?;
    }
    Ok(())
}

pub fn print_check(report: &CheckReport) -> io::Result<()> {
    let mut out = io::stdout();
    write_check(&mut out, report)
}

fn ratio_bar(passed: usize, total: usize, width: usize) -> String {
    if total == 0 {
        return format!("{}   -", "░".repeat(width));
    }
    let failed = total.saturating_sub(passed);
    let frac = (passed as f64 / total as f64).clamp(0.0, 1.0);
    let mut filled = (frac * width as f64).round() as usize;
    if failed > 0 && filled >= width {
        filled = width.saturating_sub(1);
    } else if passed > 0 && filled == 0 && width > 1 {
        filled = 1;
    }
    let empty = width.saturating_sub(filled);
    let pct = (frac * 100.0).round() as u32;
    let pct_disp = if failed > 0 && pct >= 100 { 99 } else { pct };
    format!(
        "{}{} {:>3}%",
        "█".repeat(filled),
        "░".repeat(empty),
        pct_disp
    )
}

pub fn write_check(out: &mut impl Write, report: &CheckReport) -> io::Result<()> {
    writeln!(
        out,
        "{} {}  [{} rows | {} passed | {} failed]",
        "dataslice check".bold().cyan(),
        sanitize_term(&report.path).bold(),
        report.rows,
        report.passed_count.green(),
        if report.failed_count > 0 {
            report.failed_count.red().to_string()
        } else {
            report.failed_count.to_string()
        },
    )?;
    let label = match (
        non_empty(&report.ruleset_name),
        non_empty(&report.ruleset_version),
    ) {
        (Some(n), Some(v)) => Some(format!(
            "{} (v{})",
            sanitize_term(n),
            sanitize_term(fmt_version(v))
        )),
        (Some(n), None) => Some(sanitize_term(n)),
        (None, Some(v)) => Some(format!("v{}", sanitize_term(fmt_version(v)))),
        (None, None) => None,
    };
    if let Some(label) = label {
        writeln!(out, "  ruleset: {}", label.bold())?;
    }
    if let Some(desc) = non_empty(&report.ruleset_description) {
        writeln!(out, "  {}", sanitize_term(desc))?;
    }

    if !report.dimensions.is_empty() {
        writeln!(out)?;
        writeln!(out, "{}", "DQ Dimension Summary".bold())?;
        let mut dim_table = Table::new();
        dim_table
            .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(vec!["Dimension", "Status", "Passed", "Failed", "Pass Rate"]);
        for d in &report.dimensions {
            let status_cell = match d.status {
                dataslice_core::check::DimensionStatus::Pass => {
                    Cell::new(d.status.as_str()).fg(Color::Green)
                }
                dataslice_core::check::DimensionStatus::Fail => {
                    Cell::new(d.status.as_str()).fg(Color::Red)
                }
            };
            let total = d.passed.saturating_add(d.failed);
            let bar = ratio_bar(d.passed, total, 10);
            dim_table.add_row(vec![
                Cell::new(d.dimension.as_str()),
                status_cell,
                Cell::new(d.passed),
                Cell::new(d.failed),
                Cell::new(bar),
            ]);
        }
        writeln!(out, "{dim_table}")?;
    }

    let has_rationale = report
        .results
        .iter()
        .any(|r| non_empty(&r.rationale).is_some());
    writeln!(out)?;
    writeln!(out, "{}", "Rule Results".bold())?;
    let mut table = Table::new();
    let mut headers = vec![
        "Status",
        "Severity",
        "Dimension",
        "Column",
        "Rule",
        "Detail",
    ];
    if has_rationale {
        headers.push("Rationale");
    }
    table
        .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_header(headers);
    for r in &report.results {
        let status = if r.passed {
            Cell::new("PASS").fg(Color::Green)
        } else {
            Cell::new("FAIL").fg(Color::Red)
        };
        let sev_cell = match r.severity {
            dataslice_core::check::Severity::Critical => {
                Cell::new(r.severity.as_str()).fg(Color::Red)
            }
            dataslice_core::check::Severity::High => {
                Cell::new(r.severity.as_str()).fg(Color::Yellow)
            }
            _ => Cell::new(r.severity.as_str()),
        };
        let detail_txt = if !r.samples.is_empty() && !detail_has_inline_samples(&r.check) {
            let s = r
                .samples
                .iter()
                .map(|v| sanitize_term(v))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{} (samples: {s})", sanitize_term(&r.detail))
        } else {
            sanitize_term(&r.detail)
        };
        let mut row = vec![
            status,
            sev_cell,
            Cell::new(r.dimension.as_str()),
            Cell::new(sanitize_term(&r.column)),
            Cell::new(sanitize_term(&r.check)),
            Cell::new(detail_txt),
        ];
        if has_rationale {
            row.push(Cell::new(
                non_empty(&r.rationale)
                    .map(sanitize_term)
                    .unwrap_or_default(),
            ));
        }
        table.add_row(row);
    }
    writeln!(out, "{table}")?;
    Ok(())
}

pub fn print_verify(report: &VerifyReport) -> io::Result<()> {
    let mut out = io::stdout();
    write_verify(&mut out, report)
}

pub fn write_verify(out: &mut impl Write, report: &VerifyReport) -> io::Result<()> {
    writeln!(
        out,
        "{} {}  [scope={} | {} verified | {} failed]",
        "dataslice verify".bold().cyan(),
        sanitize_term(&report.manifest_path).bold(),
        report.scope.as_str(),
        report.verified_count.green(),
        if report.failed_count > 0 {
            report.failed_count.red().to_string()
        } else {
            report.failed_count.to_string()
        },
    )?;
    writeln!(
        out,
        "  run_id: {}  |  time: {}  |  tool: {} v{}  |  cmd: {}",
        sanitize_term(&report.run_id),
        sanitize_term(&report.timestamp_utc),
        sanitize_term(&report.tool_name),
        sanitize_term(fmt_version(&report.tool_version)),
        sanitize_term(&report.command),
    )?;
    writeln!(out)?;
    let mut table = Table::new();
    table
        .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_header(vec!["Status", "Section", "Role", "Path", "Detail"]);
    for a in &report.artifacts {
        let status = match a.status {
            VerifyStatus::Verified => Cell::new(a.status.as_str()).fg(Color::Green),
            _ => Cell::new(a.status.as_str()).fg(Color::Red),
        };
        table.add_row(vec![
            status,
            Cell::new(a.section.as_str()),
            Cell::new(sanitize_term(&a.role)),
            Cell::new(sanitize_term(&a.path)),
            Cell::new(sanitize_term(&a.detail)),
        ]);
    }
    writeln!(out, "{table}")?;
    Ok(())
}

pub fn print_rules_list(report: &RulesListReport) -> io::Result<()> {
    let mut out = io::stdout();
    write_rules_list(&mut out, report)
}

pub fn write_rules_list(out: &mut impl Write, report: &RulesListReport) -> io::Result<()> {
    writeln!(
        out,
        "{} {}  [{} template(s)]",
        "dataslice rules list".bold().cyan(),
        sanitize_term(&report.directory).bold(),
        report.templates.len(),
    )?;
    if report.templates.is_empty() {
        writeln!(out, "  No .json rule packs found.")?;
        return Ok(());
    }
    writeln!(out)?;
    let mut table = Table::new();
    table
        .load_style(UTF8_FULL_CONDENSED.with_rounded_corners())
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_header(vec!["Path", "Name", "Version", "Rules", "Description"]);
    for t in &report.templates {
        table.add_row(vec![
            Cell::new(sanitize_term(&t.path)),
            Cell::new(
                non_empty(&t.name)
                    .map(sanitize_term)
                    .unwrap_or_else(|| "-".to_string()),
            ),
            Cell::new(
                non_empty(&t.version)
                    .map(|v| format!("v{}", sanitize_term(fmt_version(v))))
                    .unwrap_or_else(|| "-".to_string()),
            ),
            Cell::new(t.rule_count),
            Cell::new(
                non_empty(&t.description)
                    .map(sanitize_term)
                    .unwrap_or_else(|| "-".to_string()),
            ),
        ]);
    }
    writeln!(out, "{table}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataslice_core::check::{
        DimensionStatus, DimensionSummary, DqDimension, RuleResult, Severity,
    };

    #[test]
    fn write_check_sanitizes_controls_and_dedups_version_prefix() {
        let report = CheckReport {
            path: "data.parquet".to_string(),
            ruleset_name: Some("Credit\x1b[38;5;199mRules\nOne".to_string()),
            ruleset_version: Some("v2.0".to_string()),
            ruleset_description: Some("Line1\r\nLine2".to_string()),
            rows: 5,
            passed_count: 1,
            failed_count: 1,
            all_passed: false,
            dimensions: vec![DimensionSummary {
                dimension: DqDimension::Completeness,
                passed: 1,
                failed: 1,
                status: DimensionStatus::Fail,
            }],
            results: vec![RuleResult {
                column: "col\x07".to_string(),
                check: "max_null_pct <= 0.0%".to_string(),
                dimension: DqDimension::Completeness,
                severity: Severity::High,
                rationale: Some("why\x1b]0;title\x07\nnow".to_string()),
                evaluated_rows: None,
                passed: false,
                detail: "actual 50.00%".to_string(),
                samples: vec![],
            }],
        };
        let mut buf = Vec::new();
        write_check(&mut buf, &report).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(!text.contains("\x1b[38;5;199m"));
        assert!(!text.contains("Credit\x1b"));
        assert!(!text.contains("\x1b]0;title"));
        assert!(!text.contains('\x07'));
        assert!(text.contains("(v2.0)"));
        assert!(!text.contains("(vv2.0)"));
        assert!(text.contains("Line1  Line2"));
        assert!(text.contains("DQ Dimension Summary"));
        assert!(text.contains("Rule Results"));
        assert!(text.contains("Rationale"));
    }

    #[test]
    fn ratio_bar_handles_edges_without_rounding_failures_to_full() {
        assert_eq!(ratio_bar(0, 0, 10), "░░░░░░░░░░   -");
        assert_eq!(ratio_bar(0, 5, 10), "░░░░░░░░░░   0%");
        assert_eq!(ratio_bar(5, 5, 10), "██████████ 100%");
        assert_eq!(ratio_bar(19, 20, 10), "█████████░  95%");
        assert_eq!(ratio_bar(199, 200, 10), "█████████░  99%");
    }

    #[test]
    fn write_verify_sanitizes_control_chars() {
        use dataslice_core::provenance::{
            VerifiedArtifact, VerifyReport, VerifyScope, VerifySection, VerifyStatus,
        };
        let rep = VerifyReport {
            manifest_path: "m\x1b[38;5;199m.json".to_string(),
            run_id: "r\x07".to_string(),
            timestamp_utc: "2026-01-01".to_string(),
            tool_name: "dataslice".to_string(),
            tool_version: "0.3.0".to_string(),
            command: "evidence".to_string(),
            scope: VerifyScope::All,
            verified_count: 1,
            failed_count: 0,
            all_verified: true,
            artifacts: vec![VerifiedArtifact {
                section: VerifySection::Input,
                role: "input".to_string(),
                path: "data\x1b]0;bad\x07.parquet".to_string(),
                resolved_path: "data.parquet".to_string(),
                format: "parquet".to_string(),
                expected_size_bytes: 10,
                actual_size_bytes: Some(10),
                expected_sha256: "a".repeat(64),
                actual_sha256: Some("a".repeat(64)),
                status: VerifyStatus::Verified,
                passed: true,
                detail: "verified".to_string(),
            }],
        };
        let mut buf = Vec::new();
        write_verify(&mut buf, &rep).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(!text.contains("\x1b[38;5;199m"));
        assert!(!text.contains("\x1b]0;bad"));
        assert!(!text.contains('\x07'));
        assert!(text.contains("VERIFIED"));
    }

    #[test]
    fn write_rules_list_sanitizes_and_handles_empty() {
        use dataslice_core::check::{RulePackSummary, RulesListReport};
        let empty = RulesListReport {
            directory: "rules\x07".to_string(),
            templates: vec![],
        };
        let mut buf = Vec::new();
        write_rules_list(&mut buf, &empty).unwrap();
        let etext = String::from_utf8(buf).unwrap();
        assert!(!etext.contains('\x07'));
        assert!(etext.contains("No .json rule packs found."));

        let populated = RulesListReport {
            directory: "rules".to_string(),
            templates: vec![RulePackSummary {
                path: "rules/a\x1b]0;evil\x07.json".to_string(),
                name: Some("Pack\x1b[38;5;199m".to_string()),
                version: Some("v1.0".to_string()),
                description: Some("d1\nd2".to_string()),
                rule_count: 4,
            }],
        };
        let mut buf2 = Vec::new();
        write_rules_list(&mut buf2, &populated).unwrap();
        let ptext = String::from_utf8(buf2).unwrap();
        assert!(!ptext.contains("\x1b]0;evil"));
        assert!(!ptext.contains("\x1b[38;5;199m"));
        assert!(!ptext.contains('\x07'));
        assert!(ptext.contains("v1.0"));
        assert!(!ptext.contains("vv1.0"));
    }
}
