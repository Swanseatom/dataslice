use std::path::Path;

use anyhow::Result;
use dataslice_core::check::{self, CheckReport};
use dataslice_core::diff::{self, DiffReport};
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
    pub date_col: Option<&'a str>,
    pub streaming: bool,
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
/// and `manifest.json`) in `args.out_dir`. Returns the `CheckReport` so the caller can
/// apply `--fail-on-severity` exit-code gating after all artifacts are safely written.
pub fn run_evidence(args: &EvidenceArgs<'_>) -> Result<CheckReport> {
    if args.key.is_some() && args.baseline.is_none() {
        anyhow::bail!("--key requires --baseline");
    }
    if args.out_dir.as_os_str().is_empty() {
        anyhow::bail!("--out directory path must not be empty");
    }

    let mut inputs: Vec<(&str, &Path)> = vec![("input", args.file), ("rules", args.rules)];
    if let Some(baseline) = args.baseline {
        inputs.push(("baseline", baseline));
    }
    let snap = snapshot_inputs(&inputs)?;

    // Fail fast before expensive analysis if --out is invalid or collides with an input.
    validate_out_dir_for_snapshot(args.out_dir, &DOSSIER_FILES, &snap)?;

    let ruleset = check::load_rules(args.rules)?;
    let check_report = check::check_file(args.file, &ruleset)?;
    let profile_report = profile::profile_file_with_options(
        args.file,
        &ProfileOptions {
            date_col: args.date_col.map(str::to_string),
            group_by: None,
            streaming: args.streaming,
        },
    )?;
    let diff_report = match args.baseline {
        Some(baseline) => Some(diff::diff_files(
            baseline,
            args.file,
            args.key,
            args.date_col,
        )?),
        None => None,
    };

    let provenance = finalize_provenance("evidence", &snap)?;
    let check_for_return = check_report.clone();
    let evidence = EvidenceReport {
        check: check_report,
        profile: profile_report,
        diff: diff_report,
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

    Ok(check_for_return)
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
        let rules = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("rules")
            .join("credit_irb_template.json");

        let report = run_evidence(&EvidenceArgs {
            file: &v2,
            rules: &rules,
            out_dir: &out_dir,
            baseline: Some(&v1),
            key: Some("trade_id"),
            date_col: Some("as_of_date"),
            streaming: true,
        })
        .unwrap();

        assert_eq!(
            report.ruleset_name.as_deref(),
            Some("Credit IRB Template Ruleset")
        );
        assert!(!report.dimensions.is_empty());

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
        assert_eq!(manifest["disclaimer"].as_str(), Some(DISCLAIMER));
        assert_eq!(manifest["inputs"].as_array().unwrap().len(), 3);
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
        assert!(html.contains("<h2>Provenance</h2>"));

        let md = fs::read_to_string(out_dir.join("report.md")).unwrap();
        assert!(md.contains(DISCLAIMER));
        assert!(md.contains("\n## Provenance\n"));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn evidence_without_baseline_omits_diff_and_rejects_bad_args() {
        let base = temp_base("nobase");
        let fixtures_dir = base.join("fixtures");
        let out_dir = base.join("dossier");
        dataslice_core::gen::generate_sample_datasets(&fixtures_dir, 50, 7).unwrap();
        let v1 = fixtures_dir.join("trades_v1.parquet");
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
            date_col: None,
            streaming: false,
        })
        .is_err());

        // --out "" must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: Path::new(""),
            baseline: None,
            key: None,
            date_col: None,
            streaming: false,
        })
        .is_err());

        // --out pointing to an existing file must fail
        assert!(run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &v1,
            baseline: None,
            key: None,
            date_col: None,
            streaming: false,
        })
        .is_err());

        // Normal run without baseline
        run_evidence(&EvidenceArgs {
            file: &v1,
            rules: &rules,
            out_dir: &out_dir,
            baseline: None,
            key: None,
            date_col: None,
            streaming: false,
        })
        .unwrap();

        let report_json: serde_json::Value =
            serde_json::from_slice(&fs::read(out_dir.join("report.json")).unwrap()).unwrap();
        assert!(report_json.get("diff").is_none());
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
            date_col: None,
            streaming: false,
        });
        assert!(err.is_err());
        assert_eq!(fs::read(out_dir.join("report.json")).unwrap(), sentinel);

        let _ = fs::remove_dir_all(&base);
    }
}
