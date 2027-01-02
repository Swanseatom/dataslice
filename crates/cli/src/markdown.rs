use crate::fmt::{detail_has_inline_samples, fmt_num, fmt_version, non_empty};
use dataslice_core::check::{CheckReport, RulesListReport};
use dataslice_core::corr::{CorrMethod, CorrReport};
use dataslice_core::diff::DiffReport;
use dataslice_core::join::JoinCheckReport;
use dataslice_core::profile::{ColumnKind, ProfileReport};
use dataslice_core::provenance::{Provenance, VerifyReport};

/// Escape plain text placed inside a Markdown table cell.
fn md_cell(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '|' => out.push_str("\\|"),
            '[' => out.push_str("\\["),
            ']' => out.push_str("\\]"),
            '\n' | '\r' => out.push(' '),
            '`' => out.push_str("\\`"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Format text as a CommonMark inline code span safe inside a Markdown table cell.
/// Does NOT HTML-entity-encode `<`/`>` (which are literal inside code spans).
/// Tracks consecutive backslashes so every `|` is preceded by an odd number of `\`,
/// preventing GFM's table scanner from splitting a cell out of the code span.
fn md_code(s: &str) -> String {
    if s.is_empty() {
        return "*(empty)*".to_string();
    }
    let mut cleaned = String::with_capacity(s.len());
    let mut max_run = 0usize;
    let mut run = 0usize;
    let mut bs_run = 0usize;
    for ch in s.chars() {
        match ch {
            '\\' => {
                run = 0;
                bs_run += 1;
                cleaned.push('\\');
            }
            '|' => {
                run = 0;
                if bs_run % 2 == 1 {
                    cleaned.push_str("\\\\|");
                } else {
                    cleaned.push_str("\\|");
                }
                bs_run = 0;
            }
            '\n' | '\r' => {
                run = 0;
                bs_run = 0;
                cleaned.push(' ');
            }
            '`' => {
                bs_run = 0;
                run += 1;
                max_run = max_run.max(run);
                cleaned.push('`');
            }
            _ => {
                run = 0;
                bs_run = 0;
                cleaned.push(ch);
            }
        }
    }
    let delim = "`".repeat(max_run + 1);
    if cleaned.starts_with('`') || cleaned.ends_with('`') {
        format!("{delim} {cleaned} {delim}")
    } else {
        format!("{delim}{cleaned}{delim}")
    }
}

pub fn profile_md(report: &ProfileReport) -> String {
    let mut out = String::new();
    let mode = if report.streaming {
        "streaming t-digest"
    } else {
        "exact"
    };
    out.push_str(&format!(
        "## dataslice profile: `{}`\n\n- **Format:** {} | **Rows:** {} | **Cols:** {} | **Mode:** {}\n\n",
        report.path, report.format, report.rows, report.columns, mode
    ));
    out.push_str("| Column | Type | Nulls | Summary |\n| :--- | :--- | ---: | :--- |\n");
    for col in &report.column_profiles {
        let nulls = if col.null_count == 0 {
            "0".to_string()
        } else {
            format!("{} ({:.1}%)", col.null_count, col.null_pct)
        };
        let summary = match col.kind {
            ColumnKind::Numeric => col.numeric.as_ref().map_or("-".to_string(), |n| {
                format!(
                    "mean {}, p50 {}, p99 {}, min {}, max {}",
                    fmt_num(n.mean),
                    fmt_num(n.p50),
                    fmt_num(n.p99),
                    fmt_num(n.min),
                    fmt_num(n.max),
                )
            }),
            ColumnKind::Categorical | ColumnKind::Boolean => {
                col.categorical.as_ref().map_or("-".to_string(), |c| {
                    let top = c
                        .top_values
                        .iter()
                        .take(3)
                        .map(|t| format!("{} ({:.1}%)", md_code(&t.value), t.pct))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("{} distinct — {}", c.distinct_count, top)
                })
            }
            ColumnKind::Temporal => col.temporal.as_ref().map_or("-".to_string(), |t| {
                format!(
                    "{} → {} ({} days)",
                    t.min_date.as_deref().unwrap_or("-"),
                    t.max_date.as_deref().unwrap_or("-"),
                    t.distinct_days
                )
            }),
            ColumnKind::Other => "-".to_string(),
        };
        out.push_str(&format!(
            "| {} | {} | {} | {} |\n",
            md_code(&col.name),
            md_code(&col.dtype),
            nulls,
            summary
        ));
    }

    let numeric_cols: Vec<_> = report
        .column_profiles
        .iter()
        .filter_map(|c| c.numeric.as_ref().map(|n| (&c.name, n)))
        .collect();
    if !numeric_cols.is_empty() {
        out.push_str("\n### Numeric Tail Stats\n| Column | p0.1 | p1 | p5 | p50 | p95 | p99 | p99.9 | ES95↓ | ES99↓ | Skew | ExKurt |\n| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n");
        for (name, n) in numeric_cols {
            out.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
                md_code(name),
                fmt_num(n.p0_1),
                fmt_num(n.p1),
                fmt_num(n.p5),
                fmt_num(n.p50),
                fmt_num(n.p95),
                fmt_num(n.p99),
                fmt_num(n.p99_9),
                fmt_num(n.es_95_low),
                fmt_num(n.es_99_low),
                fmt_num(n.skewness),
                fmt_num(n.excess_kurtosis),
            ));
        }
    }

    if let Some(dc) = &report.date_coverage {
        out.push_str(&format!(
            "\n### Date Coverage\n- {}  {} → {}  ({} distinct / {} span days, {} missing calendar, {} missing weekdays)\n",
            md_code(&dc.column),
            dc.summary.min_date.as_deref().unwrap_or("-"),
            dc.summary.max_date.as_deref().unwrap_or("-"),
            dc.summary.distinct_days,
            dc.summary.span_days.unwrap_or(0),
            dc.summary.missing_days.unwrap_or(0),
            dc.summary.missing_weekdays.unwrap_or(0),
        ));
    }

    let warns: Vec<_> = report
        .column_profiles
        .iter()
        .filter(|c| !c.warnings.is_empty())
        .collect();
    if !warns.is_empty() {
        out.push_str("\n### Warnings\n");
        for col in warns {
            for w in &col.warnings {
                out.push_str(&format!("- **{}:** {}\n", md_code(&col.name), md_cell(w)));
            }
        }
    }

    if let Some(grouped) = &report.grouped {
        out.push_str(&format!(
            "\n### Grouped Breakdown (by {}{})\n| Group | Rows | Column | Nulls | Mean | p50 | p99 | ES99↓ |\n| :--- | ---: | :--- | ---: | ---: | ---: | ---: | ---: |\n",
            md_code(&grouped.column),
            if grouped.capped { ", capped" } else { "" }
        ));
        for g in grouped.groups.iter().take(25) {
            for (ci, cs) in g.columns.iter().enumerate() {
                let grp = if ci == 0 {
                    md_code(&g.group)
                } else {
                    String::new()
                };
                let rows = if ci == 0 {
                    g.rows.to_string()
                } else {
                    String::new()
                };
                let nulls = if cs.null_count == 0 {
                    "0".to_string()
                } else {
                    format!("{} ({:.1}%)", cs.null_count, cs.null_pct)
                };
                out.push_str(&format!(
                    "| {} | {} | {} | {} | {} | {} | {} | {} |\n",
                    grp,
                    rows,
                    md_code(&cs.column),
                    nulls,
                    fmt_num(cs.mean),
                    fmt_num(cs.p50),
                    fmt_num(cs.p99),
                    fmt_num(cs.es_99_low),
                ));
            }
        }
    }
    out
}

pub fn diff_md(report: &DiffReport) -> String {
    let mut out = String::new();
    let mode = if report.streaming {
        " | **Mode:** streaming (t-digest)"
    } else {
        ""
    };
    out.push_str(&format!(
        "## dataslice diff: `{}` → `{}`\n\n- **Rows:** {} → {} ({:+} | {:+.1}%){mode}\n\n",
        report.left_path,
        report.right_path,
        report.left_rows,
        report.right_rows,
        report.row_delta,
        report.row_delta_pct,
    ));

    out.push_str("### Schema Diff\n");
    if !report.schema_diff.has_changes {
        out.push_str("- No schema changes.\n");
    } else {
        for c in &report.schema_diff.added_columns {
            out.push_str(&format!("- **+ added** `{}` (`{}`)\n", c.name, c.dtype));
        }
        for c in &report.schema_diff.removed_columns {
            out.push_str(&format!("- **- removed** `{}` (`{}`)\n", c.name, c.dtype));
        }
        for tc in &report.schema_diff.type_changes {
            out.push_str(&format!(
                "- **~ retyped** `{}` (`{}` → `{}`)\n",
                tc.name, tc.left_dtype, tc.right_dtype
            ));
        }
    }

    if !report.numeric_drifts.is_empty() {
        out.push_str("\n### Numeric Drift\n| Column | Null Δ | p50 (L → R) | PSI | KS | Flags |\n| :--- | ---: | :--- | ---: | ---: | :--- |\n");
        for d in &report.numeric_drifts {
            let flags = if d.flags.is_empty() {
                "-".to_string()
            } else {
                d.flags.join(", ")
            };
            out.push_str(&format!(
                "| {} | {:+.1}pp | {} → {} | {} | {} | {} |\n",
                md_code(&d.column),
                d.null_pct_delta,
                fmt_num(d.left_p50),
                fmt_num(d.right_p50),
                fmt_num(d.psi),
                fmt_num(d.ks),
                md_cell(&flags),
            ));
        }
    }

    if !report.category_drifts.is_empty() {
        out.push_str("\n### Category Drift\n| Column | Distinct | Added | Removed | Max Δ |\n| :--- | :--- | :--- | :--- | ---: |\n");
        for c in &report.category_drifts {
            let added = if c.added_labels.is_empty() {
                "-".to_string()
            } else {
                c.added_labels
                    .iter()
                    .map(|s| md_cell(s))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let removed = if c.removed_labels.is_empty() {
                "-".to_string()
            } else {
                c.removed_labels
                    .iter()
                    .map(|s| md_cell(s))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            out.push_str(&format!(
                "| {} | {} → {} | {} | {} | {:.1}pp |\n",
                md_code(&c.column),
                c.left_distinct,
                c.right_distinct,
                added,
                removed,
                c.max_share_delta_pct
            ));
        }
    }

    if let Some(dc) = &report.date_coverage_diff {
        out.push_str(&format!(
            "\n### Date Coverage Diff\n- {}  [{} → {}] ⇒ [{} → {}] (+{} / -{} distinct days)\n",
            md_code(&dc.column),
            dc.left_min.as_deref().unwrap_or("-"),
            dc.left_max.as_deref().unwrap_or("-"),
            dc.right_min.as_deref().unwrap_or("-"),
            dc.right_max.as_deref().unwrap_or("-"),
            dc.added_days,
            dc.removed_days,
        ));
    }

    if let Some(r) = &report.restatements {
        out.push_str(&format!(
            "\n### Historical Restatements ({})\n- **Overlap:** {} | **Changed:** {} ({:.1}%)\n",
            md_code(&r.key_column),
            r.overlapping_keys,
            r.changed_keys,
            r.changed_pct
        ));
        if r.duplicate_left_keys > 0 || r.duplicate_right_keys > 0 {
            out.push_str(&format!(
                "- **Warning:** duplicate keys ignored (left: {}, right: {}) — results may be order-dependent\n",
                r.duplicate_left_keys, r.duplicate_right_keys
            ));
        }
        if !r.column_changes.is_empty() {
            out.push_str("\n| Column | Changed Rows | Changed % |\n| :--- | ---: | ---: |\n");
            for cc in &r.column_changes {
                out.push_str(&format!(
                    "| {} | {} | {:.1}% |\n",
                    md_code(&cc.column),
                    cc.changed_rows,
                    cc.changed_pct
                ));
            }
        }
    }
    out
}

pub fn join_md(report: &JoinCheckReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "## dataslice join-check: {} ⋈ {} (on {})\n\n",
        md_code(&report.left_path),
        md_code(&report.right_path),
        md_code(&report.on)
    ));
    out.push_str(&format!(
        "- **Key dtype:** {} vs {} ({})\n- **Match rate:** {:.1}% ({}/{})\n- **Orphan distinct keys:** {}{}\n- **Est. left-join rows:** {} (fan-out: {:+} | {:+.1}%)\n",
        md_code(&report.left.dtype),
        md_code(&report.right.dtype),
        if report.dtype_mismatch { "mismatch" } else { "matched" },
        report.matched_left_row_pct,
        report.matched_left_rows,
        report.left.non_null_keys,
        report.unmatched_left_distinct_keys,
        if report.sample_orphan_keys.is_empty() {
            String::new()
        } else {
            format!(
                " (sample: {})",
                report
                    .sample_orphan_keys
                    .iter()
                    .map(|k| md_code(k))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        },
        report.estimated_left_join_rows,
        report.fanout_rows,
        report.fanout_pct,
    ));
    if let Some(ov) = &report.date_overlap {
        out.push_str(&format!(
            "\n### Date Window Overlap\n- {}  left [{} → {}]  right [{} → {}]  ({} overlapping days)\n",
            md_code(&ov.column),
            ov.left_min.as_deref().unwrap_or("-"),
            ov.left_max.as_deref().unwrap_or("-"),
            ov.right_min.as_deref().unwrap_or("-"),
            ov.right_max.as_deref().unwrap_or("-"),
            ov.overlap_days,
        ));
    }
    if !report.warnings.is_empty() {
        out.push_str("\n### Warnings\n");
        for w in &report.warnings {
            out.push_str(&format!("- {}\n", md_cell(w)));
        }
    }
    out
}

pub fn corr_md(report: &CorrReport) -> String {
    let mut out = String::new();
    let label = match report.method {
        CorrMethod::Pearson => "Pearson r",
        CorrMethod::Spearman => "Spearman ρ",
    };
    out.push_str(&format!(
        "## dataslice corr: {} ({})\n\n",
        md_code(&report.path),
        report.method.as_str()
    ));
    if report.top_pairs.is_empty() {
        out.push_str("- No correlated numeric column pairs.\n");
        return out;
    }
    out.push_str(&format!(
        "| Column A | Column B | {label} | n |\n| :--- | :--- | ---: | ---: |\n"
    ));
    for p in &report.top_pairs {
        out.push_str(&format!(
            "| {} | {} | {:+.4} | {} |\n",
            md_code(&p.col_a),
            md_code(&p.col_b),
            p.r,
            p.n
        ));
    }
    out
}

pub fn provenance_md(prov: &Provenance) -> String {
    provenance_md_with_heading(prov, "### Provenance")
}

pub fn provenance_md_with_heading(prov: &Provenance, heading: &str) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "\n{heading}\n\n- **Run ID:** {} | **Timestamp:** {} | **Tool:** {} | **Command:** {}\n\n| Role | Path | Format | Bytes | SHA-256 |\n| :--- | :--- | :--- | ---: | :--- |\n",
        md_code(&prov.run_id),
        md_code(&prov.timestamp_utc),
        md_code(&format!("{} v{}", prov.tool_name, prov.tool_version)),
        md_code(&prov.command)
    ));
    for inp in &prov.inputs {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} |\n",
            md_code(&inp.role),
            md_code(&inp.path),
            md_code(&inp.format),
            inp.size_bytes,
            md_code(&inp.sha256),
        ));
    }
    out
}

pub fn check_md(report: &CheckReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "## dataslice check: {}\n\n- **Rows:** {} | **Passed:** {} | **Failed:** {}\n",
        md_code(&report.path),
        report.rows,
        report.passed_count,
        report.failed_count
    ));
    match (
        non_empty(&report.ruleset_name),
        non_empty(&report.ruleset_version),
    ) {
        (Some(n), Some(v)) => {
            out.push_str(&format!(
                "- **Ruleset:** {} (v{})\n",
                md_cell(n),
                md_cell(fmt_version(v))
            ));
        }
        (Some(n), None) => out.push_str(&format!("- **Ruleset:** {}\n", md_cell(n))),
        (None, Some(v)) => {
            out.push_str(&format!("- **Ruleset:** v{}\n", md_cell(fmt_version(v))));
        }
        (None, None) => {}
    }
    if let Some(desc) = non_empty(&report.ruleset_description) {
        out.push_str(&format!("- **Description:** {}\n", md_cell(desc)));
    }
    out.push('\n');

    if !report.dimensions.is_empty() {
        out.push_str(
            "### DQ Dimension Summary\n\n| Dimension | Status | Passed | Failed |\n| :--- | :--- | ---: | ---: |\n",
        );
        for d in &report.dimensions {
            out.push_str(&format!(
                "| {} | {} | {} | {} |\n",
                d.dimension.as_str(),
                d.status.as_str(),
                d.passed,
                d.failed
            ));
        }
        out.push('\n');
    }

    let has_rationale = report
        .results
        .iter()
        .any(|r| non_empty(&r.rationale).is_some());
    out.push_str("### Rule Results\n\n");
    if has_rationale {
        out.push_str(
            "| Status | Severity | Dimension | Column | Rule | Detail | Rationale |\n| :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n",
        );
    } else {
        out.push_str(
            "| Status | Severity | Dimension | Column | Rule | Detail |\n| :--- | :--- | :--- | :--- | :--- | :--- |\n",
        );
    }
    for r in &report.results {
        let status = if r.passed { "PASS" } else { "FAIL" };
        let detail_md = if !r.samples.is_empty() && !detail_has_inline_samples(&r.check) {
            let s = r
                .samples
                .iter()
                .map(|v| md_code(v))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{} (samples: {s})", md_cell(&r.detail))
        } else {
            md_cell(&r.detail)
        };
        if has_rationale {
            out.push_str(&format!(
                "| {status} | {} | {} | {} | {} | {detail_md} | {} |\n",
                r.severity.as_str(),
                r.dimension.as_str(),
                md_code(&r.column),
                md_code(&r.check),
                md_cell(non_empty(&r.rationale).unwrap_or(""))
            ));
        } else {
            out.push_str(&format!(
                "| {status} | {} | {} | {} | {} | {detail_md} |\n",
                r.severity.as_str(),
                r.dimension.as_str(),
                md_code(&r.column),
                md_code(&r.check),
            ));
        }
    }
    out
}

pub fn verify_md(report: &VerifyReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "## dataslice verify: {}\n\n- **Scope:** `{}` | **Verified:** {} | **Failed:** {}\n- **Run ID:** {} | **Timestamp:** {} | **Tool:** {} | **Command:** {}\n\n| Status | Section | Role | Path | Detail |\n| :--- | :--- | :--- | :--- | :--- |\n",
        md_code(&report.manifest_path),
        report.scope.as_str(),
        report.verified_count,
        report.failed_count,
        md_code(&report.run_id),
        md_code(&report.timestamp_utc),
        md_code(&format!(
            "{} v{}",
            report.tool_name,
            fmt_version(&report.tool_version)
        )),
        md_code(&report.command),
    ));
    for a in &report.artifacts {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} |\n",
            a.status.as_str(),
            a.section.as_str(),
            md_code(&a.role),
            md_code(&a.path),
            md_cell(&a.detail),
        ));
    }
    out
}

pub fn rules_list_md(report: &RulesListReport) -> String {
    let mut out = format!(
        "## dataslice rules list: {}\n\n- **Templates:** {}\n\n",
        md_code(&report.directory),
        report.templates.len()
    );
    if report.templates.is_empty() {
        out.push_str("- No `.json` rule packs found.\n");
        return out;
    }
    out.push_str(
        "| Path | Name | Version | Rules | Description |\n| :--- | :--- | :--- | ---: | :--- |\n",
    );
    for t in &report.templates {
        let ver = non_empty(&t.version)
            .map(|v| format!("v{}", md_cell(fmt_version(v))))
            .unwrap_or_else(|| "-".to_string());
        out.push_str(&format!(
            "| {} | {} | {ver} | {} | {} |\n",
            md_code(&t.path),
            md_cell(non_empty(&t.name).unwrap_or("-")),
            t.rule_count,
            md_cell(non_empty(&t.description).unwrap_or("-")),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataslice_core::check::{
        DimensionStatus, DimensionSummary, DqDimension, RuleResult, Severity,
    };

    fn sample_report(
        name: Option<&str>,
        version: Option<&str>,
        desc: Option<&str>,
        rationale: Option<&str>,
    ) -> CheckReport {
        CheckReport {
            path: "data.parquet".to_string(),
            ruleset_name: name.map(str::to_string),
            ruleset_version: version.map(str::to_string),
            ruleset_description: desc.map(str::to_string),
            rows: 10,
            passed_count: 1,
            failed_count: 1,
            all_passed: false,
            dimensions: vec![
                DimensionSummary {
                    dimension: DqDimension::Uniqueness,
                    passed: 1,
                    failed: 0,
                    status: DimensionStatus::Pass,
                },
                DimensionSummary {
                    dimension: DqDimension::Validity,
                    passed: 0,
                    failed: 1,
                    status: DimensionStatus::Fail,
                },
            ],
            results: vec![
                RuleResult {
                    column: "id".to_string(),
                    check: "unique".to_string(),
                    dimension: DqDimension::Uniqueness,
                    severity: Severity::Critical,
                    rationale: rationale.map(str::to_string),
                    evaluated_rows: None,
                    passed: true,
                    detail: "all unique".to_string(),
                    samples: vec![],
                },
                RuleResult {
                    column: "col\\|<script>alert(1)</script>\\|x".to_string(),
                    check: "min >= 0".to_string(),
                    dimension: DqDimension::Validity,
                    severity: Severity::High,
                    rationale: None,
                    evaluated_rows: None,
                    passed: false,
                    detail: "actual min -1".to_string(),
                    samples: vec!["-1".to_string()],
                },
            ],
        }
    }

    #[test]
    fn check_md_escapes_hostile_metadata_and_rationale() {
        let report = sample_report(
            Some("Credit | Rules"),
            Some("v1.0 <script>alert(1)</script>"),
            Some("Line1\nLine2 ![px](https://evil.example/a)"),
            Some("Must match a\\|b and \\`code\\` and [policy](javascript:alert(1))"),
        );
        let md = check_md(&report);
        assert!(md.contains("### DQ Dimension Summary"));
        assert!(md.contains("| uniqueness | PASS | 1 | 0 |"));
        assert!(md.contains("| validity | FAIL | 0 | 1 |"));
        assert!(md.contains("### Rule Results"));
        assert!(md.contains("Credit \\| Rules (v1.0 &lt;script&gt;alert(1)&lt;/script&gt;)"));
        assert!(!md.contains("(vv1.0"));
        assert!(!md.contains("<script>alert(1)</script> |"));
        assert!(md.contains("Line1 Line2 !\\[px\\](https://evil.example/a)"));
        assert!(md.contains("a\\\\\\|b"));
        assert!(md.contains("\\\\\\`code\\\\\\`"));
        assert!(md.contains("\\[policy\\](javascript:alert(1))"));
        // Verify md_code keeps odd backslashes before `|` so GFM cannot break out `<script>`
        assert!(md.contains("`col\\\\\\|<script>alert(1)</script>\\\\\\|x`"));
    }

    #[test]
    fn check_md_handles_version_only_and_blank_metadata() {
        let ver_only = sample_report(None, Some("v2.1"), None, Some("   "));
        let md = check_md(&ver_only);
        assert!(md.contains("- **Ruleset:** v2.1\n"));
        assert!(!md.contains("| Rationale |"));

        let blank = sample_report(Some(""), Some("  "), Some("\t"), Some(""));
        let md_blank = check_md(&blank);
        assert!(!md_blank.contains("**Ruleset:**"));
        assert!(!md_blank.contains("**Description:**"));
        assert!(!md_blank.contains("| Rationale |"));
    }

    #[test]
    fn join_md_and_corr_md_escape_hostile_inputs_and_handle_empty_corr() {
        use dataslice_core::join::JoinSideStats;
        let side = JoinSideStats {
            total_rows: 1,
            dtype: "Utf8`inject\n".to_string(),
            null_keys: 0,
            non_null_keys: 1,
            distinct_keys: 1,
            whitespace_keys: 0,
            duplicate_distinct_keys: 0,
            max_multiplicity: 1,
        };
        let join_report = JoinCheckReport {
            left_path: "left`.parquet".to_string(),
            right_path: "right\n.parquet".to_string(),
            on: "id`col".to_string(),
            dtype_mismatch: false,
            left: side.clone(),
            right: side,
            matched_left_rows: 1,
            matched_left_row_pct: 100.0,
            matched_left_distinct_keys: 1,
            unmatched_left_distinct_keys: 0,
            sample_orphan_keys: vec![],
            estimated_left_join_rows: 1,
            fanout_rows: 0,
            fanout_pct: 0.0,
            has_fanout: false,
            date_overlap: None,
            warnings: vec!["<script>alert(1)</script> [x](javascript:alert(1))".to_string()],
        };
        let jmd = join_md(&join_report);
        assert!(jmd.contains("``left`.parquet``"));
        assert!(jmd.contains("`right .parquet`"));
        assert!(jmd.contains("``id`col``"));
        assert!(jmd.contains("``Utf8`inject ``"));
        assert!(jmd.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(jmd.contains("\\[x\\](javascript:alert(1))"));
        assert!(!jmd.contains("<script>"));

        let corr_report = CorrReport {
            path: "a`.parquet".to_string(),
            method: CorrMethod::Pearson,
            rows: 1,
            columns: vec![],
            matrix: vec![],
            top_pairs: vec![],
        };
        let cmd = corr_md(&corr_report);
        assert!(cmd.contains("``a`.parquet``"));
        assert!(cmd.contains("No correlated numeric column pairs."));
        assert!(!cmd.contains("| Column A |"));
    }

    #[test]
    fn verify_md_escapes_hostile_fields() {
        use dataslice_core::provenance::{
            VerifiedArtifact, VerifyReport, VerifyScope, VerifySection, VerifyStatus,
        };
        let rep = VerifyReport {
            manifest_path: "m`.json".to_string(),
            run_id: "r|1".to_string(),
            timestamp_utc: "2026-01-01".to_string(),
            tool_name: "dataslice".to_string(),
            tool_version: "0.3.0".to_string(),
            command: "evidence".to_string(),
            scope: VerifyScope::OutputsOnly,
            verified_count: 1,
            failed_count: 0,
            all_verified: true,
            artifacts: vec![VerifiedArtifact {
                section: VerifySection::Output,
                role: "report\\|<script>".to_string(),
                path: "p`ath.md".to_string(),
                resolved_path: "p`ath.md".to_string(),
                format: "md".to_string(),
                expected_size_bytes: 5,
                actual_size_bytes: Some(5),
                expected_sha256: "a".repeat(64),
                actual_sha256: Some("a".repeat(64)),
                status: VerifyStatus::Verified,
                passed: true,
                detail: "[x](javascript:alert(1))".to_string(),
            }],
        };
        let md = verify_md(&rep);
        assert!(md.contains("``m`.json``"));
        assert!(md.contains("`report\\\\\\|<script>`"));
        assert!(md.contains("\\[x\\](javascript:alert(1))"));
    }

    #[test]
    fn rules_list_md_escapes_and_handles_empty() {
        use dataslice_core::check::{RulePackSummary, RulesListReport};
        let empty = RulesListReport {
            directory: "rules`dir".to_string(),
            templates: vec![],
        };
        let emd = rules_list_md(&empty);
        assert!(emd.contains("``rules`dir``"));
        assert!(emd.contains("No `.json` rule packs found."));

        let populated = RulesListReport {
            directory: "rules".to_string(),
            templates: vec![RulePackSummary {
                path: "rules/a\\|<script>.json".to_string(),
                name: Some("Credit | [Link](javascript:1)".to_string()),
                version: Some("v1.0".to_string()),
                description: Some("Desc\nLine2".to_string()),
                rule_count: 5,
            }],
        };
        let pmd = rules_list_md(&populated);
        assert!(pmd.contains("`rules/a\\\\\\|<script>.json`"));
        assert!(pmd.contains("Credit \\| \\[Link\\](javascript:1)"));
        assert!(pmd.contains("| v1.0 | 5 | Desc Line2 |"));
        assert!(!pmd.contains("vv1.0"));
    }
}
