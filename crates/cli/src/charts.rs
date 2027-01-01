//! Pure-Rust inline SVG chart generators for standalone HTML reports and dossiers.
//!
//! Zero JavaScript, zero external assets, theme-adaptive (light/dark/print-to-PDF),
//! and fully HTML-escaped.

use std::fmt::Write as _;

use dataslice_core::check::{DimensionSummary, RuleResult, Severity};
use dataslice_core::corr::{CorrMethod, CorrReport};
use dataslice_core::diff::NumericDrift;
use dataslice_core::stats::NumericSummary;

use crate::fmt::fmt_num;
use crate::html::esc;

const MAX_PROFILE_HISTOGRAMS: usize = 12;
const MAX_PSI_BARS: usize = 20;
const MAX_CORR_DIM: usize = 24;

#[inline]
fn truncate_label(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

/// Format pass percentage without rounding a failing dimension (`failed > 0`) up to `100%`.
#[inline]
fn fmt_pass_pct(passed: usize, failed: usize, total: usize) -> u32 {
    if total == 0 {
        return 0;
    }
    let pct = ((passed as f64 / total as f64) * 100.0).round() as u32;
    if failed > 0 && pct >= 100 {
        99
    } else {
        pct
    }
}

/// SVG `<path>` for a horizontal rectangle with independent left/right corner radii.
/// Avoids interior corner notches when stacking two segments side by side.
fn hbar_path(x: f64, y: f64, w: f64, h: f64, r_left: f64, r_right: f64) -> String {
    let rl = r_left.min(w * 0.5).min(h * 0.5).max(0.0);
    let rr = r_right.min(w * 0.5).min(h * 0.5).max(0.0);
    if rl == 0.0 && rr == 0.0 {
        return format!("M{x:.2},{y:.2}h{w:.2}v{h:.2}h-{w:.2}Z");
    }
    let inner_w = (w - rl - rr).max(0.0);
    format!(
        "M{x0:.2},{y:.2}h{iw:.2}a{rr:.2},{rr:.2} 0 0 1 {rr:.2},{rr:.2}v{ih_r:.2}a{rr:.2},{rr:.2} 0 0 1 -{rr:.2},{rr:.2}h-{iw:.2}a{rl:.2},{rl:.2} 0 0 1 -{rl:.2},-{rl:.2}v-{ih_l:.2}a{rl:.2},{rl:.2} 0 0 1 {rl:.2},-{rl:.2}Z",
        x0 = x + rl,
        iw = inner_w,
        ih_r = (h - 2.0 * rr).max(0.0),
        ih_l = (h - 2.0 * rl).max(0.0),
    )
}

/// Horizontal pass/fail stacked bar chart across DQ dimensions.
pub fn dq_pillars_svg(dimensions: &[DimensionSummary]) -> String {
    if dimensions.is_empty() {
        return String::new();
    }
    let width = 680.0_f64;
    let label_w = 124.0_f64;
    let bar_w = 400.0_f64;
    let row_h = 26.0_f64;
    let pad_top = 12.0_f64;
    let pad_bot = 12.0_f64;
    let height = pad_top + pad_bot + dimensions.len() as f64 * row_h;

    let mut out = format!(
        "<div class=\"chart-wrap\"><svg class=\"chart\" xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"DQ dimension pass/fail scorecard\">"
    );
    for (i, d) in dimensions.iter().enumerate() {
        let total = d.passed.saturating_add(d.failed);
        let y = pad_top + i as f64 * row_h;
        let by = y + 4.0;
        let bh = 16.0;
        let (pw, fw, pct) = if total > 0 {
            let p_frac = d.passed as f64 / total as f64;
            (
                p_frac * bar_w,
                (1.0 - p_frac) * bar_w,
                fmt_pass_pct(d.passed, d.failed, total),
            )
        } else {
            (0.0, 0.0, 0)
        };
        let _ = write!(
            out,
            "<text x=\"{lx:.1}\" y=\"{ty:.1}\" text-anchor=\"end\" class=\"chart-label\">{lbl}</text>",
            lx = label_w - 10.0,
            ty = y + 16.0,
            lbl = esc(d.dimension.as_str()),
        );
        let _ = write!(
            out,
            "<rect x=\"{label_w:.1}\" y=\"{by:.1}\" width=\"{bar_w:.1}\" height=\"{bh:.1}\" rx=\"3\" fill=\"currentColor\" fill-opacity=\"0.12\"/>"
        );
        if pw > 0.0 {
            let rr = if fw > 0.0 { 0.0 } else { 3.0 };
            let _ = write!(
                out,
                "<path d=\"{path}\" fill=\"#16a34a\"><title>{lbl}: {passed} passed</title></path>",
                path = hbar_path(label_w, by, pw, bh, 3.0, rr),
                lbl = esc(d.dimension.as_str()),
                passed = d.passed,
            );
        }
        if fw > 0.0 {
            let rl = if pw > 0.0 { 0.0 } else { 3.0 };
            let _ = write!(
                out,
                "<path d=\"{path}\" fill=\"#dc2626\"><title>{lbl}: {failed} failed</title></path>",
                path = hbar_path(label_w + pw, by, fw, bh, rl, 3.0),
                lbl = esc(d.dimension.as_str()),
                failed = d.failed,
            );
        }
        let _ = write!(
            out,
            "<text x=\"{rx:.1}\" y=\"{ty:.1}\" class=\"chart-val\">{passed}/{total} ({pct}%)</text>",
            rx = label_w + bar_w + 10.0,
            ty = y + 16.0,
            passed = d.passed,
        );
    }
    out.push_str("</svg></div>");
    out
}

/// Stacked severity breakdown bar for failing DQ rules.
/// Returns an empty string when all rules pass.
pub fn dq_severity_svg(results: &[RuleResult]) -> String {
    let mut crit = 0usize;
    let mut high = 0usize;
    let mut med = 0usize;
    let mut low = 0usize;
    for r in results.iter().filter(|r| !r.passed) {
        match r.severity {
            Severity::Critical => crit += 1,
            Severity::High => high += 1,
            Severity::Medium => med += 1,
            Severity::Low => low += 1,
        }
    }
    let total = crit + high + med + low;
    if total == 0 {
        return String::new();
    }

    let width = 680.0_f64;
    let height = 80.0_f64;
    let bar_x = 12.0_f64;
    let bar_w = width - 24.0;
    let bar_y = 26.0_f64;
    let bar_h = 20.0_f64;

    let parts = [
        ("critical", crit, "#991b1b"),
        ("high", high, "#dc2626"),
        ("medium", med, "#d97706"),
        ("low", low, "#64748b"),
    ];

    let mut out = format!(
        "<div class=\"chart-wrap\"><svg class=\"chart\" xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"Failed DQ rules by severity ({total} total)\">"
    );
    let _ = write!(
        out,
        "<text x=\"{bar_x:.1}\" y=\"17\" class=\"chart-label\">Failed rules by severity ({total})</text>"
    );
    let mut x = bar_x;
    for (label, count, color) in parts {
        if count == 0 {
            continue;
        }
        let w = (count as f64 / total as f64) * bar_w;
        let _ = write!(
            out,
            "<rect x=\"{x:.2}\" y=\"{bar_y:.1}\" width=\"{w:.2}\" height=\"{bar_h:.1}\" fill=\"{color}\"><title>{label}: {count}</title></rect>"
        );
        x += w;
    }

    let mut lx = bar_x;
    for (label, count, color) in parts {
        let _ = write!(
            out,
            "<rect x=\"{lx:.1}\" y=\"58\" width=\"10\" height=\"10\" rx=\"2\" fill=\"{color}\"/>\
             <text x=\"{tx:.1}\" y=\"67\" class=\"chart-val\">{label}: {count}</text>",
            tx = lx + 14.0,
        );
        lx += 155.0;
    }
    out.push_str("</svg></div>");
    out
}

/// Vertical histogram SVG with optional `p50`, `p95`, and `p99` reference markers.
pub fn histogram_svg(col_name: &str, summary: &NumericSummary) -> String {
    if summary.histogram.is_empty() {
        return String::new();
    }
    let width = 340.0_f64;
    let height = 160.0_f64;
    let pad_l = 12.0_f64;
    let pad_r = 12.0_f64;
    let pad_t = 24.0_f64;
    let pad_b = 28.0_f64;
    let plot_w = width - pad_l - pad_r;
    let plot_h = height - pad_t - pad_b;

    let max_count = summary
        .histogram
        .iter()
        .map(|b| b.count)
        .max()
        .unwrap_or(0)
        .max(1) as f64;
    let n_bins = summary.histogram.len() as f64;
    let slot_w = plot_w / n_bins;
    let gap = 2.0_f64.min(slot_w * 0.2);

    let lo = summary.histogram.first().map(|b| b.lo);
    let hi = summary.histogram.last().map(|b| b.hi);

    let title = truncate_label(col_name, 30);
    let mut out = format!(
        "<figure class=\"chart-card\"><svg class=\"chart\" xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"Histogram for {aria}\">",
        aria = esc(col_name),
    );
    let _ = write!(
        out,
        "<text x=\"{pad_l:.1}\" y=\"15\" class=\"chart-title\">{t}</text>",
        t = esc(&title)
    );
    let axis_y = pad_t + plot_h;
    let _ = write!(
        out,
        "<line x1=\"{pad_l:.1}\" y1=\"{axis_y:.1}\" x2=\"{x2:.1}\" y2=\"{axis_y:.1}\" stroke=\"currentColor\" stroke-opacity=\"0.4\" stroke-width=\"1\"/>",
        x2 = pad_l + plot_w
    );

    for (i, bin) in summary.histogram.iter().enumerate() {
        let bh = (bin.count as f64 / max_count) * plot_h;
        let bx = pad_l + i as f64 * slot_w + gap * 0.5;
        let bw = (slot_w - gap).max(1.0);
        let by = axis_y - bh;
        let _ = write!(
            out,
            "<rect x=\"{bx:.2}\" y=\"{by:.2}\" width=\"{bw:.2}\" height=\"{bh:.2}\" rx=\"1\" fill=\"#2563eb\" fill-opacity=\"0.85\"><title>[{lo_s}, {hi_s}]: {cnt}</title></rect>",
            lo_s = fmt_num(Some(bin.lo)),
            hi_s = fmt_num(Some(bin.hi)),
            cnt = bin.count,
        );
    }

    // Reference ticks for p50, p95, p99 using overflow-safe half-span scaling.
    if let (Some(lo_v), Some(hi_v)) = (lo, hi) {
        let half_span = hi_v * 0.5 - lo_v * 0.5;
        if half_span.is_finite() && half_span > 0.0 {
            for (lbl, opt_v, color) in [
                ("p50", summary.p50, "currentColor"),
                ("p95", summary.p95, "#d97706"),
                ("p99", summary.p99, "#dc2626"),
            ] {
                if let Some(v) = opt_v.filter(|x| x.is_finite()) {
                    let frac = ((v * 0.5 - lo_v * 0.5) / half_span).clamp(0.0, 1.0);
                    let tx = pad_l + frac * plot_w;
                    let _ = write!(
                        out,
                        "<line x1=\"{tx:.2}\" y1=\"{y1:.1}\" x2=\"{tx:.2}\" y2=\"{axis_y:.1}\" stroke=\"{color}\" stroke-width=\"1.2\" stroke-dasharray=\"3,2\"><title>{lbl}: {vs}</title></line>",
                        y1 = pad_t + 2.0,
                        vs = fmt_num(Some(v)),
                    );
                }
            }
        }
        let _ = write!(
            out,
            "<text x=\"{pad_l:.1}\" y=\"{ty:.1}\" class=\"chart-axis\">{lo_s}</text>\
             <text x=\"{rx:.1}\" y=\"{ty:.1}\" text-anchor=\"end\" class=\"chart-axis\">{hi_s}</text>",
            ty = height - 8.0,
            rx = pad_l + plot_w,
            lo_s = fmt_num(Some(lo_v)),
            hi_s = fmt_num(Some(hi_v)),
        );
    }

    out.push_str("</svg></figure>");
    out
}

/// Render a responsive grid of histograms for numeric columns in a profile report.
pub fn profile_histograms_html(report: &dataslice_core::profile::ProfileReport) -> String {
    let all: Vec<_> = report
        .column_profiles
        .iter()
        .filter_map(|c| {
            c.numeric
                .as_ref()
                .filter(|n| !n.histogram.is_empty())
                .map(|n| (&c.name, n))
        })
        .collect();
    if all.is_empty() {
        return String::new();
    }
    let total = all.len();
    let cap_note = if total > MAX_PROFILE_HISTOGRAMS {
        format!(" Showing first {MAX_PROFILE_HISTOGRAMS} of {total} numeric columns.")
    } else {
        String::new()
    };
    let mut out = format!(
        "<h2>Distributions</h2><div class=\"meta\">Dashed lines mark p50, p95 (amber), and p99 (red).{cap_note}</div><div class=\"chart-grid\">"
    );
    for (name, n) in all.into_iter().take(MAX_PROFILE_HISTOGRAMS) {
        out.push_str(&histogram_svg(name, n));
    }
    out.push_str("</div>");
    out
}

/// Ranked horizontal PSI bar chart with dashed `0.10` (moderate) and `0.25` (high) threshold lines.
pub fn psi_bars_svg(drifts: &[NumericDrift]) -> String {
    let mut items: Vec<(&str, f64)> = drifts
        .iter()
        .filter_map(|d| {
            d.psi
                .filter(|p| p.is_finite() && *p >= 0.0)
                .map(|p| (d.column.as_str(), p))
        })
        .collect();
    if items.is_empty() {
        return String::new();
    }
    let total_items = items.len();
    items.sort_by(|a, b| b.1.total_cmp(&a.1));
    items.truncate(MAX_PSI_BARS);

    let raw_max = items.iter().map(|(_, p)| *p).fold(0.30_f64, f64::max);
    let max_val = if raw_max <= f64::MAX / 1.08 {
        raw_max * 1.08
    } else {
        raw_max
    };
    let width = 680.0_f64;
    let label_w = 164.0_f64;
    let bar_w = 422.0_f64;
    let row_h = 24.0_f64;
    let pad_top = 24.0_f64;
    let pad_bot = 16.0_f64;
    let height = pad_top + pad_bot + items.len() as f64 * row_h;

    let mut out = String::new();
    if total_items > MAX_PSI_BARS {
        let _ = write!(
            out,
            "<div class=\"meta\">Showing top {MAX_PSI_BARS} of {total_items} numeric columns by PSI.</div>"
        );
    }
    let _ = write!(
        out,
        "<div class=\"chart-wrap\"><svg class=\"chart\" xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"PSI drift bar chart\">"
    );

    // Threshold markers (0.10 moderate, 0.25 high); split labels left/right when close.
    let close_thresholds = (0.15 / max_val) * bar_w < 36.0;
    for (thr, lbl, color, is_low) in [
        (0.10_f64, "0.10", "#d97706", true),
        (0.25_f64, "0.25", "#dc2626", false),
    ] {
        if thr <= max_val {
            let tx = label_w + (thr / max_val) * bar_w;
            let (lbl_x, anchor) = if close_thresholds {
                if is_low {
                    (tx - 3.0, "end")
                } else {
                    (tx + 3.0, "start")
                }
            } else {
                (tx, "middle")
            };
            let _ = write!(
                out,
                "<line x1=\"{tx:.2}\" y1=\"{y1:.1}\" x2=\"{tx:.2}\" y2=\"{y2:.1}\" stroke=\"{color}\" stroke-width=\"1\" stroke-dasharray=\"3,3\"/>\
                 <text x=\"{lbl_x:.2}\" y=\"15\" text-anchor=\"{anchor}\" class=\"chart-axis\" style=\"fill:{color}\">{lbl}</text>",
                y1 = pad_top - 4.0,
                y2 = height - pad_bot,
            );
        }
    }

    for (i, (col, psi)) in items.iter().enumerate() {
        let y = pad_top + i as f64 * row_h;
        let w = ((psi / max_val) * bar_w).clamp(0.0, bar_w);
        let color = if *psi >= 0.25 {
            "#dc2626"
        } else if *psi >= 0.10 {
            "#d97706"
        } else {
            "#16a34a"
        };
        let psi_str = if *psi >= 1000.0 {
            fmt_num(Some(*psi))
        } else {
            format!("{psi:.3}")
        };
        let _ = write!(
            out,
            "<text x=\"{lx:.1}\" y=\"{ty:.1}\" text-anchor=\"end\" class=\"chart-label\">{lbl}</text>\
             <rect x=\"{label_w:.1}\" y=\"{by:.1}\" width=\"{w:.2}\" height=\"14\" rx=\"2\" fill=\"{color}\"><title>{full}: PSI {psi_str}</title></rect>\
             <text x=\"{vx:.2}\" y=\"{ty:.1}\" class=\"chart-val\">{psi_str}</text>",
            lx = label_w - 8.0,
            ty = y + 14.0,
            lbl = esc(&truncate_label(col, 20)),
            by = y + 3.0,
            full = esc(col),
            vx = label_w + w + 6.0,
        );
    }

    out.push_str("</svg></div>");
    out
}

fn corr_hex(r: f64) -> String {
    let r = r.clamp(-1.0, 1.0);
    if r >= 0.0 {
        let rd = (255.0 - r * (255.0 - 220.0)).round() as u8;
        let g = (255.0 - r * (255.0 - 38.0)).round() as u8;
        let b = (255.0 - r * (255.0 - 38.0)).round() as u8;
        format!("#{rd:02x}{g:02x}{b:02x}")
    } else {
        let t = -r;
        let rd = (255.0 - t * (255.0 - 37.0)).round() as u8;
        let g = (255.0 - t * (255.0 - 99.0)).round() as u8;
        let b = (255.0 - t * (255.0 - 235.0)).round() as u8;
        format!("#{rd:02x}{g:02x}{b:02x}")
    }
}

/// Diverging blue-white-red SVG correlation heatmap matching the terminal ANSI palette.
pub fn corr_heatmap_svg(report: &CorrReport) -> String {
    let total_cols = report.columns.len();
    let n = total_cols.min(MAX_CORR_DIM);
    if n < 2 || report.matrix.len() < n {
        return String::new();
    }
    let cell = if n <= 8 {
        48.0
    } else if n <= 14 {
        36.0
    } else {
        26.0
    };
    let label_w = 144.0_f64;
    let top_h = 96.0_f64;
    let right_pad = 64.0_f64;
    let width = label_w + n as f64 * cell + right_pad;
    let height = top_h + n as f64 * cell + 16.0;
    let show_text = n <= 12;
    let method_lbl = match report.method {
        CorrMethod::Pearson => "Pearson r",
        CorrMethod::Spearman => "Spearman rho",
    };

    let mut out = String::new();
    if total_cols > MAX_CORR_DIM {
        let _ = write!(
            out,
            "<div class=\"meta\">Showing first {MAX_CORR_DIM} of {total_cols} numeric columns.</div>"
        );
    }
    let _ = write!(
        out,
        "<div class=\"chart-wrap\"><svg class=\"chart\" xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"{method_lbl} correlation heatmap\">"
    );

    for (j, col) in report.columns.iter().take(n).enumerate() {
        let cx = label_w + j as f64 * cell + cell / 2.0;
        let cy = top_h - 8.0;
        let short = truncate_label(col, 14);
        let _ = write!(
            out,
            "<text x=\"{cx:.1}\" y=\"{cy:.1}\" transform=\"rotate(-45 {cx:.1} {cy:.1})\" text-anchor=\"start\" class=\"chart-axis\">{lbl}</text>",
            lbl = esc(&short)
        );
    }

    for (i, row_col) in report.columns.iter().take(n).enumerate() {
        let ry = top_h + i as f64 * cell;
        let _ = write!(
            out,
            "<text x=\"{lx:.1}\" y=\"{ty:.1}\" text-anchor=\"end\" class=\"chart-label\">{lbl}</text>",
            lx = label_w - 8.0,
            ty = ry + cell * 0.62,
            lbl = esc(&truncate_label(row_col, 18))
        );
        let row = &report.matrix[i];
        for (j, col_name) in report.columns.iter().take(n).enumerate() {
            let rx = label_w + j as f64 * cell;
            let val = row
                .get(j)
                .copied()
                .flatten()
                .filter(|v| v.is_finite())
                .map(|v| if v == 0.0 { 0.0 } else { v });
            let (fill, txt, fg) = match val {
                Some(v) => (
                    corr_hex(v),
                    format!("{v:+.2}"),
                    if v.abs() >= 0.68 {
                        "#ffffff"
                    } else {
                        "#0f172a"
                    },
                ),
                None => ("#e5e7eb".to_string(), "-".to_string(), "#475569"),
            };
            let _ = write!(
                out,
                "<rect x=\"{rx:.1}\" y=\"{ry:.1}\" width=\"{cell:.1}\" height=\"{cell:.1}\" fill=\"{fill}\" stroke=\"#ffffff\" stroke-width=\"1\"><title>{a} vs {b}: {txt}</title></rect>",
                a = esc(row_col),
                b = esc(col_name),
            );
            if show_text {
                let _ = write!(
                    out,
                    "<text x=\"{tx:.1}\" y=\"{ty:.1}\" text-anchor=\"middle\" font-size=\"10\" font-family=\"ui-monospace, Menlo, monospace\" fill=\"{fg}\">{txt}</text>",
                    tx = rx + cell / 2.0,
                    ty = ry + cell * 0.62,
                );
            }
        }
    }

    out.push_str("</svg></div>");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataslice_core::check::{DimensionStatus, DqDimension};
    use dataslice_core::corr::CorrPair;
    use dataslice_core::profile::{ColumnKind, ColumnProfile, ProfileReport};
    use dataslice_core::stats::HistogramBin;

    fn sample_summary(lo: f64, hi: f64, bins: Vec<HistogramBin>) -> NumericSummary {
        NumericSummary {
            finite_count: 10,
            nan_count: 0,
            pos_inf_count: 0,
            neg_inf_count: 0,
            zero_count: 0,
            negative_count: 0,
            min: Some(lo),
            max: Some(hi),
            mean: Some(0.0),
            std: Some(1.0),
            p0_1: Some(lo),
            p1: Some(lo),
            p5: Some(lo),
            p25: Some(lo),
            p50: Some(0.0),
            p75: Some(hi),
            p95: Some(hi),
            p99: Some(hi),
            p99_9: Some(hi),
            es_95_low: Some(lo),
            es_99_low: Some(lo),
            es_95_high: Some(hi),
            es_99_high: Some(hi),
            skewness: Some(0.0),
            excess_kurtosis: Some(0.0),
            sentinels: vec![],
            histogram: bins,
        }
    }

    #[test]
    fn dq_pillars_and_severity_svgs_render_and_handle_empty() {
        assert!(dq_pillars_svg(&[]).is_empty());
        let dims = vec![
            DimensionSummary {
                dimension: DqDimension::Completeness,
                passed: 199,
                failed: 1,
                status: DimensionStatus::Fail,
            },
            DimensionSummary {
                dimension: DqDimension::Validity,
                passed: 2,
                failed: 0,
                status: DimensionStatus::Pass,
            },
        ];
        let svg = dq_pillars_svg(&dims);
        assert!(svg.contains("<svg "));
        assert!(svg.contains("<path "));
        assert!(svg.contains("completeness"));
        // Failing dimension must NOT round to 100%.
        assert!(svg.contains("199/200 (99%)"));
        assert!(svg.contains("2/2 (100%)"));

        let passing_rules = vec![RuleResult {
            column: "id".to_string(),
            check: "unique".to_string(),
            dimension: DqDimension::Uniqueness,
            severity: Severity::Critical,
            rationale: None,
            evaluated_rows: None,
            passed: true,
            detail: "ok".to_string(),
            samples: vec![],
        }];
        assert!(dq_severity_svg(&passing_rules).is_empty());

        let mut mixed = passing_rules;
        mixed.push(RuleResult {
            column: "lgd".to_string(),
            check: "max <= 1".to_string(),
            dimension: DqDimension::Accuracy,
            severity: Severity::High,
            rationale: None,
            evaluated_rows: None,
            passed: false,
            detail: "actual 1.5".to_string(),
            samples: vec!["1.5".to_string()],
        });
        let sev = dq_severity_svg(&mixed);
        assert!(sev.contains("Failed rules by severity (1)"));
        assert!(sev.contains("high: 1"));
        assert!(sev.contains("#dc2626"));
    }

    #[test]
    fn histogram_psi_and_corr_svgs_escape_and_guard_edge_cases() {
        // Multi-byte UTF-8 truncation does not panic.
        assert_eq!(truncate_label("héllo wörld", 5), "héllo…");

        // Empty histogram returns empty string.
        assert!(histogram_svg("empty", &sample_summary(0.0, 0.0, vec![])).is_empty());

        // Hostile label escaped & normal histogram includes p50 tick.
        let sum = sample_summary(
            0.0,
            10.0,
            vec![
                HistogramBin {
                    lo: 0.0,
                    hi: 5.0,
                    count: 5,
                },
                HistogramBin {
                    lo: 5.0,
                    hi: 10.0,
                    count: 5,
                },
            ],
        );
        let hist = histogram_svg("x<script>alert(1)</script>", &sum);
        assert!(!hist.contains("<script>"));
        assert!(hist.contains("&lt;script&gt;"));
        assert!(hist.contains("p50: 0"));
        assert!(hist.contains("stroke=\"currentColor\""));

        // Extreme [-1e308, 1e308] span does not overflow / drop p50 tick.
        let extreme = sample_summary(
            -1e308,
            1e308,
            vec![HistogramBin {
                lo: -1e308,
                hi: 1e308,
                count: 2,
            }],
        );
        assert!(histogram_svg("ext", &extreme).contains("p50: 0"));

        // profile_histograms_html cap note when > 12 numeric cols.
        let cols: Vec<ColumnProfile> = (0..14)
            .map(|i| ColumnProfile {
                name: format!("c{i}"),
                dtype: "Float64".to_string(),
                kind: ColumnKind::Numeric,
                total_count: 10,
                null_count: 0,
                null_pct: 0.0,
                numeric: Some(sum.clone()),
                categorical: None,
                temporal: None,
                warnings: vec![],
            })
            .collect();
        let prof = ProfileReport {
            path: "p.parquet".to_string(),
            format: "parquet".to_string(),
            rows: 10,
            columns: 14,
            streaming: false,
            column_profiles: cols,
            date_coverage: None,
            grouped: None,
        };
        let phtml = profile_histograms_html(&prof);
        assert!(phtml.contains("Showing first 12 of 14 numeric columns."));

        // PSI bars: empty/all-None, high PSI split threshold anchors, style fill, extreme f64::MAX, cap note.
        assert!(psi_bars_svg(&[]).is_empty());
        let mut drifts: Vec<NumericDrift> = (0..22)
            .map(|i| NumericDrift {
                column: format!("col_{i}"),
                left_null_pct: 0.0,
                right_null_pct: 0.0,
                null_pct_delta: 0.0,
                left_mean: Some(1.0),
                right_mean: Some(2.0),
                left_p50: Some(1.0),
                right_p50: Some(2.0),
                left_p99: Some(3.0),
                right_p99: Some(4.0),
                psi: Some(if i == 0 { 12.4 } else { 0.05 }),
                ks: Some(0.5),
                scale_shift_ratio: None,
                total_finite_loss: false,
                flags: vec![],
            })
            .collect();
        drifts.push(NumericDrift {
            column: "nan_col".to_string(),
            left_null_pct: 0.0,
            right_null_pct: 0.0,
            null_pct_delta: 0.0,
            left_mean: None,
            right_mean: None,
            left_p50: None,
            right_p50: None,
            left_p99: None,
            right_p99: None,
            psi: Some(f64::NAN),
            ks: None,
            scale_shift_ratio: None,
            total_finite_loss: false,
            flags: vec![],
        });
        drifts[1].column = "a\"b".to_string();
        drifts[1].psi = Some(f64::MAX);
        let psi = psi_bars_svg(&drifts);
        assert!(psi.contains("text-anchor=\"end\""));
        assert!(psi.contains("text-anchor=\"start\""));
        assert!(psi.contains("style=\"fill:#d97706\""));
        assert!(psi.contains("Showing top 20 of 22"));
        assert!(psi.contains("a&quot;b"));
        assert!(!psi.contains("nan_col"));

        // corr_hex: small negative correlation stays blue-ish (b >= r && b >= g).
        let small_neg = corr_hex(-0.05);
        let r = u8::from_str_radix(&small_neg[1..3], 16).unwrap();
        let g = u8::from_str_radix(&small_neg[3..5], 16).unwrap();
        let b = u8::from_str_radix(&small_neg[5..7], 16).unwrap();
        assert!(b >= r && b >= g, "expected blue tint, got {small_neg}");

        // Correlation heatmap: n < 2 empty, escaping, -0.0 normalization, cap note.
        let tiny_corr = CorrReport {
            path: "d.parquet".to_string(),
            method: CorrMethod::Pearson,
            rows: 5,
            columns: vec!["only".to_string()],
            matrix: vec![vec![Some(1.0)]],
            top_pairs: vec![],
        };
        assert!(corr_heatmap_svg(&tiny_corr).is_empty());

        let corr = CorrReport {
            path: "data.parquet".to_string(),
            method: CorrMethod::Pearson,
            rows: 10,
            columns: vec!["c<1>".to_string(), "c2".to_string()],
            matrix: vec![vec![Some(1.0), Some(-0.0)], vec![Some(-0.8), None]],
            top_pairs: vec![CorrPair {
                col_a: "c<1>".to_string(),
                col_b: "c2".to_string(),
                r: -0.8,
                n: 10,
            }],
        };
        let hm = corr_heatmap_svg(&corr);
        assert!(hm.contains("&lt;1&gt;"));
        assert!(hm.contains("-0.80"));
        assert!(!hm.contains("-0.00"));
        assert!(hm.contains("+0.00"));
    }
}
