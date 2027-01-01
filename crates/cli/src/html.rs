use crate::charts;
use crate::fmt::{detail_has_inline_samples, fmt_num, fmt_version, non_empty};
use dataslice_core::check::{CheckReport, RulesListReport};
use dataslice_core::corr::{CorrMethod, CorrReport};
use dataslice_core::diff::DiffReport;
use dataslice_core::join::JoinCheckReport;
use dataslice_core::profile::{ColumnKind, ProfileReport};
use dataslice_core::provenance::{Provenance, VerifyReport};

pub(crate) fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

pub(crate) fn wrap_page(title: &str, body: &str) -> String {
    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>{title}</title>
<style>
  :root {{ color-scheme: light dark; }}
  body {{ font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; max-width: 1120px; margin: 2rem auto; padding: 0 1.25rem; line-height: 1.45; }}
  h1 {{ font-size: 1.45rem; margin-bottom: 0.25rem; }}
  h2 {{ font-size: 1.1rem; margin-top: 1.75rem; }}
  .meta {{ opacity: 0.75; margin-bottom: 1.25rem; font-size: 0.92rem; }}
  table {{ border-collapse: collapse; width: 100%; font-size: 0.9rem; margin-top: 0.5rem; }}
  th, td {{ border: 1px solid color-mix(in srgb, currentColor 18%, transparent); padding: 0.45rem 0.65rem; text-align: left; }}
  th {{ background: color-mix(in srgb, currentColor 6%, transparent); font-weight: 600; }}
  code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.85em; overflow-wrap: anywhere; }}
  .num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  .badge {{ display: inline-block; padding: 0.1rem 0.45rem; border-radius: 4px; font-size: 0.78rem; font-weight: 600; }}
  .pass {{ background: #dcfce7; color: #166534; }}
  .fail {{ background: #fee2e2; color: #991b1b; }}
  .warn {{ background: #fef3c7; color: #92400e; }}
  ul.warns {{ padding-left: 1.2rem; }}
  .chart-wrap {{ margin: 0.75rem 0 1rem; overflow-x: auto; }}
  .chart-grid {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(290px, 1fr)); gap: 0.75rem; margin: 0.75rem 0 1rem; }}
  .chart-card {{ margin: 0; border: 1px solid color-mix(in srgb, currentColor 18%, transparent); border-radius: 6px; padding: 0.4rem; background: color-mix(in srgb, currentColor 4%, transparent); break-inside: avoid; }}
  .chart {{ width: 100%; height: auto; display: block; max-width: 720px; print-color-adjust: exact; -webkit-print-color-adjust: exact; }}
  .chart-title {{ font-size: 12px; font-weight: 600; fill: currentColor; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  .chart-label {{ font-size: 11px; fill: currentColor; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  .chart-val {{ font-size: 11px; fill: color-mix(in srgb, currentColor 82%, transparent); font-variant-numeric: tabular-nums; }}
  .chart-axis {{ font-size: 10px; fill: color-mix(in srgb, currentColor 68%, transparent); font-variant-numeric: tabular-nums; }}
  @media print {{ :root {{ color-scheme: light; }} body {{ margin: 0; max-width: none; }} .chart-wrap {{ overflow: visible; break-inside: avoid; }} .chart-card {{ break-inside: avoid; }} }}
</style>
</head>
<body>
{body}
</body>
</html>
"#,
        title = esc(title),
    )
}

pub fn profile_html(report: &ProfileReport) -> String {
    let b = profile_body_html(report);
    wrap_page(&format!("dataslice profile - {}", report.path), &b)
}

pub(crate) fn profile_body_html(report: &ProfileReport) -> String {
    let mode = if report.streaming {
        "streaming (t-digest)"
    } else {
        "exact"
    };
    let mut b = format!(
        "<h1>dataslice profile: <code>{}</code></h1><div class=\"meta\">Format: {} &middot; Rows: {} &middot; Cols: {} &middot; Mode: {}</div>",
        esc(&report.path),
        esc(&report.format),
        report.rows,
        report.columns,
        mode
    );
    b.push_str("<table><thead><tr><th>Column</th><th>Type</th><th class=\"num\">Nulls</th><th>Summary</th></tr></thead><tbody>");
    for c in &report.column_profiles {
        let nulls = if c.null_count == 0 {
            "0".to_string()
        } else {
            format!("{} ({:.1}%)", c.null_count, c.null_pct)
        };
        let summary = match c.kind {
            ColumnKind::Numeric => c.numeric.as_ref().map_or("-".to_string(), |n| {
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
                c.categorical.as_ref().map_or("-".to_string(), |cat| {
                    let top = cat
                        .top_values
                        .iter()
                        .take(3)
                        .map(|t| format!("<code>{}</code> ({:.1}%)", esc(&t.value), t.pct))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("{} distinct &mdash; {}", cat.distinct_count, top)
                })
            }
            ColumnKind::Temporal => c.temporal.as_ref().map_or("-".to_string(), |t| {
                format!(
                    "{} &rarr; {} ({} days)",
                    esc(t.min_date.as_deref().unwrap_or("-")),
                    esc(t.max_date.as_deref().unwrap_or("-")),
                    t.distinct_days
                )
            }),
            ColumnKind::Other => "-".to_string(),
        };
        b.push_str(&format!(
            "<tr><td><code>{}</code></td><td><code>{}</code></td><td class=\"num\">{}</td><td>{}</td></tr>",
            esc(&c.name),
            esc(&c.dtype),
            esc(&nulls),
            summary
        ));
    }
    b.push_str("</tbody></table>");

    let numeric_cols: Vec<_> = report
        .column_profiles
        .iter()
        .filter_map(|c| c.numeric.as_ref().map(|n| (&c.name, n)))
        .collect();
    if !numeric_cols.is_empty() {
        b.push_str("<h2>Numeric Tail Stats</h2><table><thead><tr><th>Column</th><th class=\"num\">p0.1</th><th class=\"num\">p1</th><th class=\"num\">p5</th><th class=\"num\">p50</th><th class=\"num\">p95</th><th class=\"num\">p99</th><th class=\"num\">p99.9</th><th class=\"num\">ES95&darr;</th><th class=\"num\">ES99&darr;</th><th class=\"num\">Skew</th><th class=\"num\">ExKurt</th></tr></thead><tbody>");
        for (name, n) in numeric_cols {
            b.push_str(&format!(
                "<tr><td><code>{}</code></td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
                esc(name),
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
        b.push_str("</tbody></table>");
    }

    b.push_str(&charts::profile_histograms_html(report));

    if let Some(dc) = &report.date_coverage {
        b.push_str(&format!(
            "<h2>Date Coverage</h2><p><code>{}</code>: {} &rarr; {} ({} distinct / {} span days, {} missing calendar, {} missing weekdays)</p>",
            esc(&dc.column),
            esc(dc.summary.min_date.as_deref().unwrap_or("-")),
            esc(dc.summary.max_date.as_deref().unwrap_or("-")),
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
        b.push_str("<h2>Warnings</h2><ul class=\"warns\">");
        for col in warns {
            for w in &col.warnings {
                b.push_str(&format!(
                    "<li><span class=\"badge warn\">!</span> <code>{}</code>: {}</li>",
                    esc(&col.name),
                    esc(w)
                ));
            }
        }
        b.push_str("</ul>");
    }

    if let Some(grouped) = &report.grouped {
        b.push_str(&format!(
            "<h2>Grouped Breakdown (by <code>{}</code>{})</h2><table><thead><tr><th>Group</th><th class=\"num\">Rows</th><th>Column</th><th class=\"num\">Nulls</th><th class=\"num\">Mean</th><th class=\"num\">p50</th><th class=\"num\">p99</th><th class=\"num\">ES99&darr;</th></tr></thead><tbody>",
            esc(&grouped.column),
            if grouped.capped { ", capped" } else { "" }
        ));
        for g in grouped.groups.iter().take(25) {
            for (ci, cs) in g.columns.iter().enumerate() {
                let grp = if ci == 0 {
                    format!("<code>{}</code>", esc(&g.group))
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
                b.push_str(&format!(
                    "<tr><td>{}</td><td class=\"num\">{}</td><td><code>{}</code></td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
                    grp,
                    rows,
                    esc(&cs.column),
                    esc(&nulls),
                    fmt_num(cs.mean),
                    fmt_num(cs.p50),
                    fmt_num(cs.p99),
                    fmt_num(cs.es_99_low),
                ));
            }
        }
        b.push_str("</tbody></table>");
    }
    b
}

pub fn diff_html(report: &DiffReport) -> String {
    let b = diff_body_html(report);
    wrap_page("dataslice diff", &b)
}

pub(crate) fn diff_body_html(report: &DiffReport) -> String {
    let mode = if report.streaming {
        " | Mode: streaming (t-digest)"
    } else {
        ""
    };
    let mut b = format!(
        "<h1>dataslice diff: <code>{}</code> &rarr; <code>{}</code></h1><div class=\"meta\">Rows: {} &rarr; {} ({:+} | {:+.1}%){mode}</div>",
        esc(&report.left_path),
        esc(&report.right_path),
        report.left_rows,
        report.right_rows,
        report.row_delta,
        report.row_delta_pct,
    );
    b.push_str("<h2>Schema Diff</h2>");
    if !report.schema_diff.has_changes {
        b.push_str("<p><span class=\"badge pass\">OK</span> No schema changes.</p>");
    } else {
        b.push_str("<ul>");
        for c in &report.schema_diff.added_columns {
            b.push_str(&format!(
                "<li><span class=\"badge pass\">+</span> added <code>{}</code> (<code>{}</code>)</li>",
                esc(&c.name),
                esc(&c.dtype)
            ));
        }
        for c in &report.schema_diff.removed_columns {
            b.push_str(&format!(
                "<li><span class=\"badge fail\">-</span> removed <code>{}</code> (<code>{}</code>)</li>",
                esc(&c.name),
                esc(&c.dtype)
            ));
        }
        for tc in &report.schema_diff.type_changes {
            b.push_str(&format!(
                "<li><span class=\"badge warn\">~</span> retyped <code>{}</code> (<code>{}</code> &rarr; <code>{}</code>)</li>",
                esc(&tc.name),
                esc(&tc.left_dtype),
                esc(&tc.right_dtype)
            ));
        }
        b.push_str("</ul>");
    }

    if !report.numeric_drifts.is_empty() {
        b.push_str("<h2>Numeric Drift</h2>");
        b.push_str(&charts::psi_bars_svg(&report.numeric_drifts));
        b.push_str("<table><thead><tr><th>Column</th><th class=\"num\">Null Δ</th><th>p50 (L &rarr; R)</th><th class=\"num\">PSI</th><th class=\"num\">KS</th><th>Flags</th></tr></thead><tbody>");
        for d in &report.numeric_drifts {
            let flags = if d.flags.is_empty() {
                "-".to_string()
            } else {
                esc(&d.flags.join(", "))
            };
            b.push_str(&format!(
                "<tr><td><code>{}</code></td><td class=\"num\">{:+.1}pp</td><td>{} &rarr; {}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td>{}</td></tr>",
                esc(&d.column),
                d.null_pct_delta,
                fmt_num(d.left_p50),
                fmt_num(d.right_p50),
                fmt_num(d.psi),
                fmt_num(d.ks),
                flags,
            ));
        }
        b.push_str("</tbody></table>");
    }

    if !report.category_drifts.is_empty() {
        b.push_str("<h2>Category Drift</h2><table><thead><tr><th>Column</th><th>Distinct</th><th>Added</th><th>Removed</th><th class=\"num\">Max &Delta;</th></tr></thead><tbody>");
        for c in &report.category_drifts {
            let added = if c.added_labels.is_empty() {
                "-".to_string()
            } else {
                esc(&c.added_labels.join(", "))
            };
            let removed = if c.removed_labels.is_empty() {
                "-".to_string()
            } else {
                esc(&c.removed_labels.join(", "))
            };
            b.push_str(&format!(
                "<tr><td><code>{}</code></td><td>{} &rarr; {}</td><td>{}</td><td>{}</td><td class=\"num\">{:.1}pp</td></tr>",
                esc(&c.column),
                c.left_distinct,
                c.right_distinct,
                added,
                removed,
                c.max_share_delta_pct,
            ));
        }
        b.push_str("</tbody></table>");
    }

    if let Some(dc) = &report.date_coverage_diff {
        b.push_str(&format!(
            "<h2>Date Coverage Diff</h2><p><code>{}</code>: [{} &rarr; {}] &rArr; [{} &rarr; {}] (+{} / -{} distinct days)</p>",
            esc(&dc.column),
            esc(dc.left_min.as_deref().unwrap_or("-")),
            esc(dc.left_max.as_deref().unwrap_or("-")),
            esc(dc.right_min.as_deref().unwrap_or("-")),
            esc(dc.right_max.as_deref().unwrap_or("-")),
            dc.added_days,
            dc.removed_days,
        ));
    }

    if let Some(r) = &report.restatements {
        b.push_str(&format!(
            "<h2>Historical Restatements (<code>{}</code>)</h2><div class=\"meta\">Overlap: {} &middot; Changed: {} ({:.1}%)</div>",
            esc(&r.key_column),
            r.overlapping_keys,
            r.changed_keys,
            r.changed_pct
        ));
        if r.duplicate_left_keys > 0 || r.duplicate_right_keys > 0 {
            b.push_str(&format!(
                "<p><span class=\"badge warn\">!</span> duplicate keys ignored (left: {}, right: {}) &mdash; results may be order-dependent</p>",
                r.duplicate_left_keys, r.duplicate_right_keys
            ));
        }
        if !r.column_changes.is_empty() {
            b.push_str("<table><thead><tr><th>Column</th><th class=\"num\">Changed Rows</th><th class=\"num\">Changed %</th></tr></thead><tbody>");
            for cc in &r.column_changes {
                b.push_str(&format!(
                    "<tr><td><code>{}</code></td><td class=\"num\">{}</td><td class=\"num\">{:.1}%</td></tr>",
                    esc(&cc.column),
                    cc.changed_rows,
                    cc.changed_pct
                ));
            }
            b.push_str("</tbody></table>");
        }
    }
    b
}

pub fn join_html(report: &JoinCheckReport) -> String {
    let b = join_body_html(report);
    wrap_page("dataslice join-check", &b)
}

pub(crate) fn join_body_html(report: &JoinCheckReport) -> String {
    let mut b = format!(
        "<h1>dataslice join-check: <code>{}</code> &bowtie; <code>{}</code></h1><div class=\"meta\">on=<code>{}</code> &middot; match rate: {:.1}% &middot; orphans: {} &middot; est. rows: {} ({:+} | {:+.1}%)</div>",
        esc(&report.left_path),
        esc(&report.right_path),
        esc(&report.on),
        report.matched_left_row_pct,
        report.unmatched_left_distinct_keys,
        report.estimated_left_join_rows,
        report.fanout_rows,
        report.fanout_pct
    );
    b.push_str("<table><thead><tr><th>Side</th><th class=\"num\">Rows</th><th class=\"num\">Distinct</th><th class=\"num\">Nulls</th><th class=\"num\">Whitespace</th><th class=\"num\">Duplicates</th><th class=\"num\">Max Mult</th></tr></thead><tbody>");
    b.push_str(&format!(
        "<tr><td>left</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
        report.left.total_rows, report.left.distinct_keys, report.left.null_keys, report.left.whitespace_keys, report.left.duplicate_distinct_keys, report.left.max_multiplicity
    ));
    b.push_str(&format!(
        "<tr><td>right</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr></tbody></table>",
        report.right.total_rows, report.right.distinct_keys, report.right.null_keys, report.right.whitespace_keys, report.right.duplicate_distinct_keys, report.right.max_multiplicity
    ));
    if !report.sample_orphan_keys.is_empty() {
        let sample = report
            .sample_orphan_keys
            .iter()
            .map(|k| format!("<code>{}</code>", esc(k)))
            .collect::<Vec<_>>()
            .join(", ");
        b.push_str(&format!("<p>Sample orphan keys: {sample}</p>"));
    }
    if let Some(ov) = &report.date_overlap {
        b.push_str(&format!(
            "<h2>Date Window Overlap</h2><p><code>{}</code>: left [{} &rarr; {}] &middot; right [{} &rarr; {}] ({} overlapping days)</p>",
            esc(&ov.column),
            esc(ov.left_min.as_deref().unwrap_or("-")),
            esc(ov.left_max.as_deref().unwrap_or("-")),
            esc(ov.right_min.as_deref().unwrap_or("-")),
            esc(ov.right_max.as_deref().unwrap_or("-")),
            ov.overlap_days,
        ));
    }
    if !report.warnings.is_empty() {
        b.push_str("<h2>Warnings</h2><ul class=\"warns\">");
        for w in &report.warnings {
            b.push_str(&format!(
                "<li><span class=\"badge warn\">!</span> {}</li>",
                esc(w)
            ));
        }
        b.push_str("</ul>");
    }
    b
}

pub fn corr_html(report: &CorrReport) -> String {
    let b = corr_body_html(report);
    wrap_page("dataslice corr", &b)
}

pub(crate) fn corr_body_html(report: &CorrReport) -> String {
    let label = match report.method {
        CorrMethod::Pearson => "Pearson r",
        CorrMethod::Spearman => "Spearman &rho;",
    };
    let mut b = format!(
        "<h1>dataslice corr: <code>{}</code></h1><div class=\"meta\">Method: {} &middot; Rows: {} &middot; Numeric cols: {}</div>",
        esc(&report.path),
        report.method.as_str(),
        report.rows,
        report.columns.len()
    );
    if report.top_pairs.is_empty() {
        b.push_str("<p>No correlated numeric column pairs.</p>");
        return b;
    }
    b.push_str(&charts::corr_heatmap_svg(report));
    b.push_str(&format!(
        "<table><thead><tr><th>Column A</th><th>Column B</th><th class=\"num\">{label}</th><th class=\"num\">n</th></tr></thead><tbody>"
    ));
    for p in &report.top_pairs {
        b.push_str(&format!(
            "<tr><td><code>{}</code></td><td><code>{}</code></td><td class=\"num\">{:+.4}</td><td class=\"num\">{}</td></tr>",
            esc(&p.col_a),
            esc(&p.col_b),
            p.r,
            p.n
        ));
    }
    b.push_str("</tbody></table>");
    b
}

pub fn provenance_html_fragment(prov: &Provenance) -> String {
    let mut b = format!(
        "<h2>Provenance</h2><div class=\"meta\">Run ID: <code>{}</code> &middot; Timestamp: <code>{}</code> &middot; Tool: <code>{} v{}</code> &middot; Command: <code>{}</code></div>",
        esc(&prov.run_id),
        esc(&prov.timestamp_utc),
        esc(&prov.tool_name),
        esc(&prov.tool_version),
        esc(&prov.command)
    );
    b.push_str("<table><thead><tr><th>Role</th><th>Path</th><th>Format</th><th class=\"num\">Bytes</th><th>SHA-256</th></tr></thead><tbody>");
    for inp in &prov.inputs {
        b.push_str(&format!(
            "<tr><td><code>{}</code></td><td><code>{}</code></td><td><code>{}</code></td><td class=\"num\">{}</td><td><code>{}</code></td></tr>",
            esc(&inp.role),
            esc(&inp.path),
            esc(&inp.format),
            inp.size_bytes,
            esc(&inp.sha256),
        ));
    }
    b.push_str("</tbody></table>");
    b
}

pub fn append_provenance_html(mut page: String, prov: &Provenance) -> String {
    let frag = provenance_html_fragment(prov);
    if let Some(pos) = page.rfind("</body>") {
        page.insert_str(pos, &frag);
        page
    } else {
        page.push_str(&frag);
        page
    }
}

pub fn check_html(report: &CheckReport) -> String {
    let b = check_body_html(report);
    wrap_page("dataslice check", &b)
}

pub(crate) fn check_body_html(report: &CheckReport) -> String {
    let mut b = format!(
        "<h1>dataslice check: <code>{}</code></h1><div class=\"meta\">Rows: {} &middot; Passed: {} &middot; Failed: {}</div>",
        esc(&report.path),
        report.rows,
        report.passed_count,
        report.failed_count
    );
    let mut meta = String::new();
    match (
        non_empty(&report.ruleset_name),
        non_empty(&report.ruleset_version),
    ) {
        (Some(name), Some(ver)) => {
            meta.push_str(&format!(
                "<strong>{}</strong> v{}",
                esc(name),
                esc(fmt_version(ver))
            ));
        }
        (Some(name), None) => meta.push_str(&format!("<strong>{}</strong>", esc(name))),
        (None, Some(ver)) => meta.push_str(&format!("v{}", esc(fmt_version(ver)))),
        (None, None) => {}
    }
    if let Some(desc) = non_empty(&report.ruleset_description) {
        if !meta.is_empty() {
            meta.push_str(" &mdash; ");
        }
        meta.push_str(&esc(desc));
    }
    if !meta.is_empty() {
        b.push_str(&format!("<div class=\"meta\">{meta}</div>"));
    }

    if !report.dimensions.is_empty() {
        b.push_str("<h2>DQ Dimension Summary</h2>");
        b.push_str(&charts::dq_pillars_svg(&report.dimensions));
        b.push_str(&charts::dq_severity_svg(&report.results));
        b.push_str("<table><thead><tr><th>Dimension</th><th>Status</th><th class=\"num\">Passed</th><th class=\"num\">Failed</th></tr></thead><tbody>");
        for d in &report.dimensions {
            let badge = match d.status {
                dataslice_core::check::DimensionStatus::Pass => {
                    "<span class=\"badge pass\">PASS</span>"
                }
                dataslice_core::check::DimensionStatus::Fail => {
                    "<span class=\"badge fail\">FAIL</span>"
                }
            };
            b.push_str(&format!(
                "<tr><td>{}</td><td>{badge}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
                d.dimension.as_str(),
                d.passed,
                d.failed
            ));
        }
        b.push_str("</tbody></table>");
    }

    let has_rationale = report
        .results
        .iter()
        .any(|r| non_empty(&r.rationale).is_some());
    b.push_str("<h2>Rule Results</h2><table><thead><tr><th>Status</th><th>Severity</th><th>Dimension</th><th>Column</th><th>Rule</th><th>Detail</th>");
    if has_rationale {
        b.push_str("<th>Rationale</th>");
    }
    b.push_str("</tr></thead><tbody>");
    for r in &report.results {
        let badge = if r.passed {
            "<span class=\"badge pass\">PASS</span>"
        } else {
            "<span class=\"badge fail\">FAIL</span>"
        };
        let detail_html = if !r.samples.is_empty() && !detail_has_inline_samples(&r.check) {
            let s = r
                .samples
                .iter()
                .map(|v| format!("<code>{}</code>", esc(v)))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{} (samples: {s})", esc(&r.detail))
        } else {
            esc(&r.detail)
        };
        b.push_str(&format!(
            "<tr><td>{badge}</td><td>{}</td><td>{}</td><td><code>{}</code></td><td><code>{}</code></td><td>{detail_html}</td>",
            r.severity.as_str(),
            r.dimension.as_str(),
            esc(&r.column),
            esc(&r.check),
        ));
        if has_rationale {
            b.push_str(&format!(
                "<td>{}</td>",
                esc(non_empty(&r.rationale).unwrap_or(""))
            ));
        }
        b.push_str("</tr>");
    }
    b.push_str("</tbody></table>");
    b
}

pub fn verify_html(report: &VerifyReport) -> String {
    let mut b = format!(
        "<h1>dataslice verify: <code>{}</code></h1><div class=\"meta\">Scope: <code>{}</code> &middot; Verified: {} &middot; Failed: {}</div><div class=\"meta\">Run ID: <code>{}</code> &middot; Timestamp: <code>{}</code> &middot; Tool: <code>{} v{}</code> &middot; Command: <code>{}</code></div>",
        esc(&report.manifest_path),
        report.scope.as_str(),
        report.verified_count,
        report.failed_count,
        esc(&report.run_id),
        esc(&report.timestamp_utc),
        esc(&report.tool_name),
        esc(fmt_version(&report.tool_version)),
        esc(&report.command),
    );
    b.push_str("<table><thead><tr><th>Status</th><th>Section</th><th>Role</th><th>Path</th><th>Detail</th></tr></thead><tbody>");
    for a in &report.artifacts {
        let badge = if a.passed {
            format!("<span class=\"badge pass\">{}</span>", a.status.as_str())
        } else {
            format!("<span class=\"badge fail\">{}</span>", a.status.as_str())
        };
        b.push_str(&format!(
            "<tr><td>{badge}</td><td>{}</td><td><code>{}</code></td><td><code>{}</code></td><td>{}</td></tr>",
            a.section.as_str(),
            esc(&a.role),
            esc(&a.path),
            esc(&a.detail),
        ));
    }
    b.push_str("</tbody></table>");
    wrap_page("dataslice verify", &b)
}

pub fn rules_list_html(report: &RulesListReport) -> String {
    let mut b = format!(
        "<h1>dataslice rules list: <code>{}</code></h1><div class=\"meta\">Templates: {}</div>",
        esc(&report.directory),
        report.templates.len()
    );
    if report.templates.is_empty() {
        b.push_str("<p>No <code>.json</code> rule packs found.</p>");
        return wrap_page("dataslice rules list", &b);
    }
    b.push_str("<table><thead><tr><th>Path</th><th>Name</th><th>Version</th><th class=\"num\">Rules</th><th>Description</th></tr></thead><tbody>");
    for t in &report.templates {
        let ver = non_empty(&t.version)
            .map(|v| format!("v{}", esc(fmt_version(v))))
            .unwrap_or_else(|| "-".to_string());
        b.push_str(&format!(
            "<tr><td><code>{}</code></td><td>{}</td><td>{ver}</td><td class=\"num\">{}</td><td>{}</td></tr>",
            esc(&t.path),
            esc(non_empty(&t.name).unwrap_or("-")),
            t.rule_count,
            esc(non_empty(&t.description).unwrap_or("-")),
        ));
    }
    b.push_str("</tbody></table>");
    wrap_page("dataslice rules list", &b)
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
            failed_count: 0,
            all_passed: true,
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
                    column: "lgd".to_string(),
                    check: "max <= 1".to_string(),
                    dimension: DqDimension::Validity,
                    severity: Severity::High,
                    rationale: None,
                    evaluated_rows: None,
                    passed: false,
                    detail: "actual max 1.2".to_string(),
                    samples: vec!["1.2".to_string()],
                },
            ],
        }
    }

    #[test]
    fn check_html_escapes_and_handles_partial_or_blank_metadata() {
        let hostile = sample_report(
            Some("A & B"),
            Some("v1.0<script>"),
            Some("\"quoted\" 'desc'"),
            Some("<b>why</b>"),
        );
        let html = check_html(&hostile);
        assert!(html.contains("<strong>A &amp; B</strong> v1.0&lt;script&gt;"));
        assert!(!html.contains("vv1.0"));
        assert!(html.contains("&quot;quoted&quot; &#39;desc&#39;"));
        assert!(html.contains("<td>&lt;b&gt;why&lt;/b&gt;</td>"));
        assert!(html.contains("<th class=\"num\">Passed</th>"));
        assert!(html.contains("<span class=\"badge pass\">PASS</span>"));
        assert!(html.contains("<span class=\"badge fail\">FAIL</span>"));

        let ver_only = sample_report(None, Some("1.0"), None, Some("  "));
        let h_ver = check_html(&ver_only);
        assert!(h_ver.contains("<div class=\"meta\">v1.0</div>"));
        assert!(!h_ver.contains("<th>Rationale</th>"));

        let blank = sample_report(Some(""), Some(" "), Some(""), Some(""));
        let h_blank = check_html(&blank);
        assert!(!h_blank.contains("<strong></strong>"));
        assert!(!h_blank.contains("&mdash;"));
        assert!(!h_blank.contains("<th>Rationale</th>"));
    }

    #[test]
    fn verify_html_escapes_hostile_fields() {
        use dataslice_core::provenance::{
            VerifiedArtifact, VerifyReport, VerifyScope, VerifySection, VerifyStatus,
        };
        let rep = VerifyReport {
            manifest_path: "m<script>.json".to_string(),
            run_id: "r&1".to_string(),
            timestamp_utc: "2026-01-01".to_string(),
            tool_name: "dataslice".to_string(),
            tool_version: "0.3.0".to_string(),
            command: "evidence".to_string(),
            scope: VerifyScope::All,
            verified_count: 0,
            failed_count: 1,
            all_verified: false,
            artifacts: vec![VerifiedArtifact {
                section: VerifySection::Output,
                role: "rep<b>".to_string(),
                path: "out\"1.html".to_string(),
                resolved_path: "out\"1.html".to_string(),
                format: "html".to_string(),
                expected_size_bytes: 10,
                actual_size_bytes: Some(12),
                expected_sha256: "a".repeat(64),
                actual_sha256: Some("b".repeat(64)),
                status: VerifyStatus::SizeMismatch,
                passed: false,
                detail: "bad <img onerror=1>".to_string(),
            }],
        };
        let h = verify_html(&rep);
        assert!(!h.contains("<script>"));
        assert!(!h.contains("<img onerror=1>"));
        assert!(h.contains("SIZE_MISMATCH"));
    }

    #[test]
    fn rules_list_html_escapes_and_handles_empty() {
        use dataslice_core::check::{RulePackSummary, RulesListReport};
        let empty = RulesListReport {
            directory: "rules<b>".to_string(),
            templates: vec![],
        };
        let eh = rules_list_html(&empty);
        assert!(eh.contains("rules&lt;b&gt;"));
        assert!(eh.contains("No <code>.json</code> rule packs found."));

        let populated = RulesListReport {
            directory: "rules".to_string(),
            templates: vec![RulePackSummary {
                path: "rules/a\"1.json".to_string(),
                name: Some("<script>x</script>".to_string()),
                version: Some("v2.0".to_string()),
                description: Some("a & b".to_string()),
                rule_count: 3,
            }],
        };
        let ph = rules_list_html(&populated);
        assert!(!ph.contains("<script>"));
        assert!(ph.contains("<td>v2.0</td>"));
        assert!(!ph.contains("vv2.0"));
        assert!(ph.contains("a &amp; b"));
    }
}
