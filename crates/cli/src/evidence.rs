use std::path::Path;

use anyhow::Result;
use dataslice_core::check::{self, CheckReport};
use dataslice_core::corr::{self, CorrMethod, CorrReport};
use dataslice_core::diff::{self, DiffReport};
use dataslice_core::join::{self, JoinCheckReport};
use dataslice_core::profile::{self, ProfileOptions, ProfileReport};
use dataslice_core::provenance::{
    finalize_provenance, sha256_bytes, snapshot_inputs, validate_out_dir_for_snapshot,
    write_files_in_dir_for_snapshot, FileProvenance, Provenance,
};
use serde::Serialize;

use crate::{html, markdown};

pub const DISCLAIMER: &str = "Technical DQ evidence aligned with common BCBS 239 / ECB EGIM / PRA SS1/23 dimensions. Does not constitute legal compliance certification.";

const DOSSIER_FILES: [&str; 4] = ["report.json", "report.md", "report.html", "manifest.json"];

#[derive(Debug, Serialize)]
pub struct EvidenceReport {
    pub check: CheckReport,
    pub profile: ProfileReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff: Option<DiffReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_check: Option<JoinCheckReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub corr: Option<CorrReport>,
    pub provenance: Provenance,
    pub disclaimer: &'static str,
}

#[derive(Debug, Serialize)]
pub struct EvidenceManifest {
    #[serde(flatten)]
    pub provenance: Provenance,
    pub outputs: Vec<FileProvenance>,
    pub disclaimer: &'static str,
}

pub struct EvidenceArgs<'a> {
    pub file: &'a Path,
    pub rules: &'a Path,
    pub out_dir: &'a Path,
    pub baseline: Option<&'a Path>,
    pub key: Option<&'a str>,
    pub lookup: Option<&'a Path>,
    pub on: Option<&'a str>,
    pub corr: bool,
    pub corr_method: CorrMethod,
    pub date_col: Option<&'a str>,
    pub streaming: bool,
    pub as_of: Option<i32>,
}

pub struct EvidenceOutcome {
    pub report: EvidenceReport,
    /// `(fanout_rows, fanout_pct)` when `--lookup` detected duplicate-key fan-out.
    pub join_fanout: Option<(i64, f64)>,
}

fn build_evidence_md(report: &EvidenceReport) -> String {
    let mut out = String::new();
    out.push_str("# dataslice Evidence Dossier\n\n");
    out.push_str(&markdown::check_md(&report.check));
    out.push_str("\n---\n\n");
    out.push_str(&markdown::profile_md(&report.profile));
    if let Some(ref diff) = report.diff {
        out.push_str("\n---\n\n");
        out.push_str(&markdown::diff_md(diff));
    }
    if let Some(ref join_check) = report.join_check {
        out.push_str("\n---\n\n");
        out.push_str(&markdown::join_md(join_check));
    }
    if let Some(ref corr) = report.corr {
        out.push_str("\n---\n\n");
        out.push_str(&markdown::corr_md(corr));
    }
    out.push_str("\n---\n");
    out.push_str(&markdown::provenance_md_with_heading(
        &report.provenance,
        "## Provenance",
    ));
    out.push_str(&format!("\n---\n\n> *{DISCLAIMER}*\n"));
    out
}

fn build_evidence_html(report: &EvidenceReport) -> String {
    let mut body = String::new();
    body.push_str("<div class=\"meta\"><strong>dataslice Evidence Dossier</strong></div>");
    body.push_str(&html::check_body_html(&report.check));
    body.push_str("<hr style=\"margin:2rem 0;opacity:0.25\" />");
    body.push_str(&html::profile_body_html(&report.profile));
    if let Some(ref diff) = report.diff {
        body.push_str("<hr style=\"margin:2rem 0;opacity:0.25\" />");
        body.push_str(&html::diff_body_html(diff));
    }
    if let Some(ref join_check) = report.join_check {
        body.push_str("<hr style=\"margin:2rem 0;opacity:0.25\" />");
        body.push_str(&html::join_body_html(join_check));
    }
    if let Some(ref corr) = report.corr {
        body.push_str("<hr style=\"margin:2rem 0;opacity:0.25\" />");
        body.push_str(&html::corr_body_html(corr));
    }
    body.push_str("<hr style=\"margin:2rem 0;opacity:0.25\" />");
    body.push_str(&html::provenance_html_fragment(&report.provenance));
    body.push_str(&format!(
        "<footer class=\"meta\" style=\"margin-top:2rem;padding-top:1rem;border-top:1px solid color-mix(in srgb, currentColor 18%, transparent)\">{}</footer>",
        html::esc(DISCLAIMER)
    ));
    html::wrap_page("dataslice Evidence Dossier", &body)
}

fn output_entry(role: &str, path: &Path, format: &str, bytes: &[u8]) -> FileProvenance {
    FileProvenance {
        role: role.to_string(),
        path: path.display().to_string(),
        format: format.to_string(),
        size_bytes: bytes.len() as u64,
        sha256: sha256_bytes(bytes),
    }
}

/// Generate a self-contained evidence dossier (`report.html`, `report.md`, `report.json`,
/// and `manifest.json`) in `args.out_dir`. Returns the `EvidenceOutcome` so the caller can
/// apply `--fail-on-severity` / `--fail-on-fanout` exit-code gating after all artifacts
/// are safely written.
pub fn run_evidence(args: &EvidenceArgs<'_>) -> Result<EvidenceOutcome> {
    if args.key.is_some() && args.baseline.is_none() {
        anyhow::bail!("--key requires --baseline");
    }
    if args.key.is_some_and(|s| s.trim().is_empty()) {
        anyhow::bail!("--key column name must not be empty");
    }
    if args.lookup.is_some() && args.on.is_none() {
        anyhow::bail!("--lookup requires --on <COLUMN>");
    }
    if args.on.is_some() && args.lookup.is_none() {
        anyhow::bail!("--on requires --lookup <FILE>");
    }
    if args.on.is_some_and(|s| s.trim().is_empty()) {
        anyhow::bail!("--on column name must not be empty");
    }
    if args.out_dir.as_os_str().is_empty() {
        anyhow::bail!("--out directory path must not be empty");
    }

    let mut inputs: Vec<(&str, &Path)> = vec![("input", args.file), ("rules", args.rules)];
    if let Some(baseline) = args.baseline {
        inputs.push(("baseline", baseline));
    }
    if let Some(lookup) = args.lookup {
        inputs.push(("lookup", lookup));
    }
    let snap = snapshot_inputs(&inputs)?;

    // Fail fast before expensive analysis if --out is invalid or collides with an input.
    validate_out_dir_for_snapshot(args.out_dir, &DOSSIER_FILES, &snap)?;

    let ruleset = check::load_rules(args.rules)?;
    let check_report = check::check_file_with_options(
        args.file,
        &ruleset,
        &check::CheckOptions { as_of: args.as_of },
    )?;
    let profile_report = profile::profile_file_with_options(
        args.file,
        &ProfileOptions {
            date_col: args.date_col.map(str::to_string),
            group_by: None,
            streaming: args.streaming,
        },
    )?;
    let diff_report = match args.baseline {
        Some(baseline) => Some(diff::diff_files_with_options(
            baseline,
            args.file,
            &diff::DiffOptions {
                key: args.key,
                date_col: args.date_col,
                streaming: args.streaming,
            },
        )?),
        None => None,
    };
    let join_report = match (args.lookup, args.on) {
        (Some(lookup), Some(on)) => Some(join::check_join(args.file, lookup, on, None)?),
        _ => None,
    };
    let corr_report = if args.corr {
        Some(corr::correlate_file_with_method(
            args.file,
            None,
            args.corr_method,
        )?)
    } else {
        None
    };

    let provenance = finalize_provenance("evidence", &snap)?;
    let join_fanout = join_report
        .as_ref()
        .filter(|j| j.has_fanout)
        .map(|j| (j.fanout_rows, j.fanout_pct));
    let evidence = EvidenceReport {
        check: check_report,
        profile: profile_report,
        diff: diff_report,
        join_check: join_report,
        corr: corr_report,
        provenance: provenance.clone(),
        disclaimer: DISCLAIMER,
    };

    let mut json_str = serde_json::to_string_pretty(&evidence)?;
    json_str.push('\n');
    let md_str = build_evidence_md(&evidence);
    let html_str = build_evidence_html(&evidence);

    let outputs = vec![
        output_entry(
            "report_html",
            &args.out_dir.join("report.html"),
            "html",
            html_str.as_bytes(),
        ),
        output_entry(
            "report_md",
            &args.out_dir.join("report.md"),
            "md",
            md_str.as_bytes(),
        ),
        output_entry(
            "report_json",
            &args.out_dir.join("report.json"),
            "json",
            json_str.as_bytes(),
        ),
    ];

    let manifest = EvidenceManifest {
        provenance,
        outputs,
        disclaimer: DISCLAIMER,
    };
    let mut manifest_json = serde_json::to_string_pretty(&manifest)?;
    manifest_json.push('\n');

    write_files_in_dir_for_snapshot(
        args.out_dir,
        &[
            ("report.json", json_str.as_bytes()),
            ("report.md", md_str.as_bytes()),
            ("report.html", html_str.as_bytes()),
            ("manifest.json", manifest_json.as_bytes()),
        ],
        &snap,
    )?;

    Ok(EvidenceOutcome {
        report: evidence,
        join_fanout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_base(tag: &str) -> std::path::PathBuf {
        let pid = std::process::id();
        let base = std::env::temp_dir().join(format!("dataslice_evidence_{tag}_{pid}"));
        let _ = fs::remove_dir_all(&base);
        base
    }

    #[test]
    fn evidence_generates_dossier_with_matching_manifest_checksums() {
        let base = temp_base("full");
        let fixtures_dir = base.join("fixtures");
        let out_dir = base.join("dossier");

        dataslice_core::gen::generate_sample_datasets(&fixtures_dir, 200, 42).unwrap();
        let v1 = fixtures_dir.join("trades_v1.parquet");
        let v2 = fixtures_dir.join("trades_v2.parquet");
        let cp = fixtures_dir.join("counterparties.parquet");
        let rules = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("rules")
            .join("credit_irb_template.json");

        let outcome = run_evidence(&EvidenceArgs {
            file: &v2,
            rules: &rules,
            out_dir: &out_dir,
            baseline: Some(&v1),
            key: Some("trade_id"),
            lookup: Some(&cp),
            on: Some("counterparty_id"),
            corr: true,
            corr_method: CorrMethod::Spearman,
            date_col: Some("as_of_date"),
            streaming: true,
            as_of: None,
        })
        .unwrap();

        assert_eq!(
            outcome.report.check.ruleset_name.as_deref(),
            Some("Credit IRB Template Ruleset")
        );
        assert!(!outcome.report.check.dimensions.is_empty());
        assert!(
            outcome.join_fanout.is_some(),
            "generated counterparties.parquet contains duplicate keys causing fan-out"
        );

        for name in DOSSIER_FILES {
            assert!(out_dir.join(name).exists(), "missing {name}");
        }

        let report_json: serde_json::Value =
            serde_json::from_slice(&fs::read(out_dir.join("report.json")).unwrap()).unwrap();
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(out_dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(
            report_json["provenance"]["run_id"], manifest["run_id"],
            "report.json and manifest.json run_id must match"
        );
        assert_eq!(report_json["profile"]["streaming"], true);
        assert_eq!(report_json["diff"]["streaming"], true);
        let md_text = fs::read_to_string(out_dir.join("report.md")).unwrap();
        let html_text = fs::read_to_string(out_dir.join("report.html")).unwrap();
        assert!(md_text.contains("streaming (t-digest)"));
        assert!(html_text.contains("streaming (t-digest)"));
        assert!(html_text.contains("<svg "));
        assert!(html_text.contains("DQ dimension pass/fail scorecard"));
        assert!(html_text.contains("PSI drift bar chart"));
        assert!(html_text.contains("correlation heatmap"));
        assert!(report_json.get("join_check").is_some());
        assert!(report_json.get("corr").is_some());
        assert_eq!(report_json["corr"]["method"], "spearman");
        assert_eq!(manifest["disclaimer"].as_str(), Some(DISCLAIMER));
        assert_eq!(manifest["inputs"].as_array().unwrap().len(), 4);
        assert!(manifest["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["role"] == "lookup"));
        let outputs = manifest["outputs"].as_array().unwrap();
        assert_eq!(outputs.len(), 3);
        for entry in outputs {
            let p = Path::new(entry["path"].as_str().unwrap());
            let actual_bytes = fs::read(p).unwrap();
            assert_eq!(
                entry["size_bytes"].as_u64(),
                Some(actual_bytes.len() as u64)
            );
            assert_eq!(
                entry["sha256"].as_str(),
                Some(sha256_bytes(&actual_bytes).as_str())
            );
        }

        let html = fs::read_to_string(out_dir.join("report.html")).unwrap();
        assert_eq!(html.matches("<!DOCTYPE html>").count(), 1);
        assert_eq!(html.matches("<body>").count(), 1);
        assert_eq!(html.matches("</body>").count(), 1);
        assert!(html.contains(DISCLAIMER));
        assert!(html.contains("DQ Dimension Summary"));
        assert!(html.contains("dataslice join-check"));
        assert!(html.contains("dataslice corr"));
        assert!(html.contains("<h2>Provenance</h2>"));

        let md = fs::read_to_string(out_dir.join("report.md")).unwrap();
        assert!(md.contains(DISCLAIMER));
        assert!(md.contains("## dataslice join-check"));
        assert!(md.contains("## dataslice corr"));
        assert!(md.contains("\n## Provenance\n"));

        // Round-trip cryptographic verification of the generated dossier manifest
        let verify_report = dataslice_core::provenance::verify_manifest(
            &out_dir.join("manifest.json"),
            &dataslice_core::provenance::VerifyOptions::default(),
        )
        .unwrap();
        assert!(verify_report.all_verified);
        assert_eq!(verify_report.verified_count, 7); // 4 inputs + 3 outputs

        // Relocate dossier and delete original raw inputs -> --outputs-only verifies cleanly
        let relocated = base.join("archived_dossier");
        fs::rename(&out_dir, &relocated).unwrap();
        fs::remove_dir_all(&fixtures_dir).unwrap();
        for bdir in [None, Some(relocated.clone())] {
            let rel_rep = dataslice_core::provenance::verify_manifest(
                &relocated.join("manifest.json"),
                &dataslice_core::provenance::VerifyOptions {
                    base_dir: bdir,
                    scope: dataslice_core::provenance::VerifyScope::OutputsOnly,
                },
            )
            .unwrap();
            assert!(rel_rep.all_verified);
            assert_eq!(rel_rep.verified_count, 3);
        }

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn evidence_without_baseline_omits_diff_and_rejects_bad_args() {
        let base = temp_base("nobase");
        let fixtures_dir = base.join("fixtures");
        let out_dir = base.join("dossier");
        dataslice_core::gen::generate_sample_datasets(&fixtures_dir, 50, 7).unwrap();
        let v1 = fixtures_dir.join("trades_v1.parquet");
        let cp = fixtures_dir.join("counterparties.parquet");
        let rules = base.join("hostile_rules.json");
        fs::write(
            &rules,
            r#"{
                "name": "Hostile </body> <script>",
                "rules": [{
                    "column": "trade_id",
                    "unique": true,
                    "rationale": "</body> <script>alert(1)</script> | `code`"
                }]
            }"#,
        )
        .unwrap();

        // --key without --baseline must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &out_dir,
            baseline: None,
            key: Some("trade_id"),
            lookup: None,
            on: None,
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        })
        .is_err());

        // --lookup without --on must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &out_dir,
            baseline: None,
            key: None,
            lookup: Some(&cp),
            on: None,
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        })
        .is_err());

        // --on without --lookup must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &out_dir,
            baseline: None,
            key: None,
            lookup: None,
            on: Some("counterparty_id"),
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        })
        .is_err());

        // --on "" / whitespace must fail without creating out_dir
        let empty_on_dir = base.join("should_not_exist");
        for bad_on in ["", "   "] {
            assert!(run_evidence(&EvidenceArgs {
                file: &v1,
                rules: &rules,
                out_dir: &empty_on_dir,
                baseline: None,
                key: None,
                lookup: Some(&cp),
                on: Some(bad_on),
                corr: false,
                corr_method: CorrMethod::Pearson,
                date_col: None,
                streaming: false,
                as_of: None,
            })
            .is_err());
        }
        assert!(!empty_on_dir.exists());

        // --out "" must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: Path::new(""),
            baseline: None,
            key: None,
            lookup: None,
            on: None,
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        })
        .is_err());

        // --out pointing to an existing file must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &v1,
            baseline: None,
            key: None,
            lookup: None,
            on: None,
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        })
        .is_err());

        // Normal run without baseline/lookup/corr
        let no_lookup_outcome = run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &out_dir,
            baseline: None,
            key: None,
            lookup: None,
            on: None,
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        })
        .unwrap();
        assert!(no_lookup_outcome.join_fanout.is_none());

        let report_json: serde_json::Value =
            serde_json::from_slice(&fs::read(out_dir.join("report.json")).unwrap()).unwrap();
        assert!(report_json.get("diff").is_none());
        assert!(report_json.get("join_check").is_none());
        assert!(report_json.get("corr").is_none());
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(out_dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["inputs"].as_array().unwrap().len(), 2);

        let html = fs::read_to_string(out_dir.join("report.html")).unwrap();
        assert_eq!(html.matches("<!DOCTYPE html>").count(), 1);
        assert_eq!(html.matches("<body>").count(), 1);
        assert_eq!(html.matches("</body>").count(), 1);
        assert!(!html.contains("<script>alert(1)</script>"));
        let md = fs::read_to_string(out_dir.join("report.md")).unwrap();
        assert!(md.contains("\n## Provenance\n"));
        assert!(!md.contains("dataslice diff"));
        assert!(!md.contains("dataslice join-check"));
        assert!(!md.contains("dataslice corr"));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn evidence_collision_leaves_existing_dossier_intact() {
        let base = temp_base("collision");
        let fixtures_dir = base.join("fixtures");
        let out_dir = base.join("dossier");
        dataslice_core::gen::generate_sample_datasets(&fixtures_dir, 20, 1).unwrap();
        let v1 = fixtures_dir.join("trades_v1.parquet");
        let rules = out_dir.join("manifest.json");
        fs::create_dir_all(&out_dir).unwrap();
        fs::write(&rules, r#"{"rules":[{"column":"trade_id","unique":true}]}"#).unwrap();
        let sentinel = b"existing-report-json";
        fs::write(out_dir.join("report.json"), sentinel).unwrap();

        let err = run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &out_dir,
            baseline: None,
            key: None,
            lookup: None,
            on: None,
            corr: false,
            corr_method: CorrMethod::Pearson,
            date_col: None,
            streaming: false,
            as_of: None,
        });
        assert!(err.is_err());
        assert_eq!(fs::read(out_dir.join("report.json")).unwrap(), sentinel);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn evidence_tui_switches_tabs_and_renders_80x24() {
        use crossterm::event::{KeyCode, KeyEvent};
        use ratatui::backend::TestBackend;
        use ratatui::Terminal;

        let base = temp_base("evtui");
        let fixtures_dir = base.join("fixtures");
        let out_dir = base.join("dossier");
        dataslice_core::gen::generate_sample_datasets(&fixtures_dir, 40, 9).unwrap();
        let v1 = fixtures_dir.join("trades_v1.parquet");
        let v2 = fixtures_dir.join("trades_v2.parquet");
        let rules = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("rules")
            .join("credit_irb_template.json");

        let outcome = run_evidence(&EvidenceArgs {
            file: &v2,
            rules: &rules,
            out_dir: &out_dir,
            baseline: Some(&v1),
            key: None,
            lookup: None,
            on: None,
            corr: true,
            corr_method: CorrMethod::Pearson,
            date_col: Some("as_of_date"),
            streaming: false,
            as_of: None,
        })
        .unwrap();

        let mut st = crate::tui::EvidenceTuiState::new(&outcome.report);
        assert_eq!(st.tabs.len(), 4);
        let mut term = Terminal::new(TestBackend::new(80, 24)).unwrap();
        for key in ['1', '2', '3', '4', ']', '['] {
            st.handle_key(KeyEvent::from(KeyCode::Char(key)), &outcome.report);
            term.draw(|f| {
                let area = f.area();
                crate::tui::draw_evidence_view(f, area, &outcome.report, &mut st);
            })
            .unwrap();
        }
        // Searching on tab 1 blocks tab switching (`2`, `]`) and `q` quit.
        st.handle_key(KeyEvent::from(KeyCode::Char('1')), &outcome.report);
        st.handle_key(KeyEvent::from(KeyCode::Char('/')), &outcome.report);
        assert!(!st.handle_key(KeyEvent::from(KeyCode::Char('2')), &outcome.report));
        assert!(!st.handle_key(KeyEvent::from(KeyCode::Char(']')), &outcome.report));
        assert!(!st.handle_key(KeyEvent::from(KeyCode::Char('q')), &outcome.report));
        assert_eq!(st.current_tab(), crate::tui::EvidenceTab::Check);
        st.handle_key(KeyEvent::from(KeyCode::Esc), &outcome.report);
        assert!(st.handle_key(KeyEvent::from(KeyCode::Char('q')), &outcome.report));
        let _ = fs::remove_dir_all(&base);

        // 3-tab dossier (`baseline: None, corr: true`) numbers Corr as tab `3` and selects it via `'3'`.
        let base3 = temp_base("evtui3");
        let fix3 = base3.join("fixtures");
        dataslice_core::gen::generate_sample_datasets(&fix3, 20, 5).unwrap();
        let out3 = run_evidence(&EvidenceArgs {
            file: &fix3.join("trades_v1.parquet"),
            rules: &rules,
            out_dir: &base3.join("dossier"),
            baseline: None,
            key: None,
            lookup: None,
            on: None,
            corr: true,
            corr_method: CorrMethod::Pearson,
            date_col: Some("as_of_date"),
            streaming: false,
            as_of: None,
        })
        .unwrap();
        let mut st3 = crate::tui::EvidenceTuiState::new(&out3.report);
        assert_eq!(st3.tabs.len(), 3);
        st3.handle_key(KeyEvent::from(KeyCode::Char('3')), &out3.report);
        assert_eq!(st3.current_tab(), crate::tui::EvidenceTab::Corr);
        term.draw(|f| {
            let area = f.area();
            crate::tui::draw_evidence_view(f, area, &out3.report, &mut st3);
        })
        .unwrap();
        let buf3 = term.backend().buffer();
        let s3: String = (0..buf3.area.height)
            .map(|y| {
                (0..buf3.area.width)
                    .map(|x| buf3[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(s3.contains("[3 Corr]"));
        assert!(s3.contains("1-3/[/]"));
        let _ = fs::remove_dir_all(&base3);
    }
}
