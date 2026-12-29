use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use arrow::array::{
    Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde::{Deserialize, Serialize};

use crate::io::open_batches_projected;
use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DqDimension {
    Completeness,
    Validity,
    Accuracy,
    Consistency,
    Uniqueness,
    Timeliness,
    Stability,
}

impl DqDimension {
    pub fn as_str(self) -> &'static str {
        match self {
            DqDimension::Completeness => "completeness",
            DqDimension::Validity => "validity",
            DqDimension::Accuracy => "accuracy",
            DqDimension::Consistency => "consistency",
            DqDimension::Uniqueness => "uniqueness",
            DqDimension::Timeliness => "timeliness",
            DqDimension::Stability => "stability",
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Low,
    Medium,
    #[default]
    High,
    Critical,
}

impl Severity {
    pub fn as_str(self) -> &'static str {
        match self {
            Severity::Low => "low",
            Severity::Medium => "medium",
            Severity::High => "high",
            Severity::Critical => "critical",
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnRule {
    pub column: String,
    #[serde(default)]
    pub max_null_pct: Option<f64>,
    #[serde(default)]
    pub min: Option<f64>,
    #[serde(default)]
    pub max: Option<f64>,
    #[serde(default)]
    pub allowed_values: Option<Vec<String>>,
    #[serde(default)]
    pub unique: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dimension: Option<DqDimension>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<Severity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuleSet {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub rules: Vec<ColumnRule>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DimensionSummary {
    pub dimension: DqDimension,
    pub passed: usize,
    pub failed: usize,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleResult {
    pub column: String,
    pub check: String,
    pub dimension: DqDimension,
    pub severity: Severity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CheckReport {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ruleset_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ruleset_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ruleset_description: Option<String>,
    pub rows: usize,
    pub passed_count: usize,
    pub failed_count: usize,
    pub all_passed: bool,
    pub dimensions: Vec<DimensionSummary>,
    pub results: Vec<RuleResult>,
}

impl CheckReport {
    /// Returns true if any failed check has severity `>= min_severity`.
    pub fn has_failure_at_or_above(&self, min_severity: Severity) -> bool {
        self.results
            .iter()
            .any(|r| !r.passed && r.severity >= min_severity)
    }
}

pub fn validate_rules(ruleset: &RuleSet) -> Result<()> {
    if ruleset.rules.is_empty() {
        return Err(Error::InvalidRule(
            "ruleset must contain at least one rule".to_string(),
        ));
    }
    for rule in &ruleset.rules {
        let has_any = rule.max_null_pct.is_some()
            || rule.min.is_some()
            || rule.max.is_some()
            || rule.allowed_values.is_some()
            || rule.unique == Some(true);
        if !has_any {
            return Err(Error::InvalidRule(format!(
                "column '{}' has no checks configured",
                rule.column
            )));
        }
        if let Some(p) = rule.max_null_pct {
            if !p.is_finite() || !(0.0..=100.0).contains(&p) {
                return Err(Error::InvalidRule(format!(
                    "column '{}' max_null_pct ({p}) must be between 0 and 100",
                    rule.column
                )));
            }
        }
        if let Some(lo) = rule.min {
            if !lo.is_finite() {
                return Err(Error::InvalidRule(format!(
                    "column '{}' min ({lo}) must be finite",
                    rule.column
                )));
            }
        }
        if let Some(hi) = rule.max {
            if !hi.is_finite() {
                return Err(Error::InvalidRule(format!(
                    "column '{}' max ({hi}) must be finite",
                    rule.column
                )));
            }
        }
        if let (Some(lo), Some(hi)) = (rule.min, rule.max) {
            if lo > hi {
                return Err(Error::InvalidRule(format!(
                    "column '{}' min ({lo}) must be <= max ({hi})",
                    rule.column
                )));
            }
        }
    }
    Ok(())
}

pub fn load_rules(path: &Path) -> Result<RuleSet> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let rules: RuleSet = serde_json::from_reader(reader)?;
    validate_rules(&rules)?;
    Ok(rules)
}

fn is_numeric(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

enum NumSample {
    Finite(f64),
    NaN,
    PosInf,
    NegInf,
}

fn extract_num_sample(array: &dyn Array, row: usize) -> Option<NumSample> {
    if array.is_null(row) {
        return None;
    }
    let v = match array.data_type() {
        DataType::Float64 => array.as_any().downcast_ref::<Float64Array>()?.value(row),
        DataType::Float32 => array.as_any().downcast_ref::<Float32Array>()?.value(row) as f64,
        DataType::Int8 => array.as_any().downcast_ref::<Int8Array>()?.value(row) as f64,
        DataType::Int16 => array.as_any().downcast_ref::<Int16Array>()?.value(row) as f64,
        DataType::Int32 => array.as_any().downcast_ref::<Int32Array>()?.value(row) as f64,
        DataType::Int64 => array.as_any().downcast_ref::<Int64Array>()?.value(row) as f64,
        DataType::UInt8 => array.as_any().downcast_ref::<UInt8Array>()?.value(row) as f64,
        DataType::UInt16 => array.as_any().downcast_ref::<UInt16Array>()?.value(row) as f64,
        DataType::UInt32 => array.as_any().downcast_ref::<UInt32Array>()?.value(row) as f64,
        DataType::UInt64 => array.as_any().downcast_ref::<UInt64Array>()?.value(row) as f64,
        _ => return None,
    };
    Some(if v.is_nan() {
        NumSample::NaN
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            NumSample::PosInf
        } else {
            NumSample::NegInf
        }
    } else {
        NumSample::Finite(v)
    })
}

struct ColState {
    dtype: DataType,
    is_numeric: bool,
    nulls: usize,
    nan_count: usize,
    pos_inf_count: usize,
    neg_inf_count: usize,
    min: Option<f64>,
    max: Option<f64>,
    bad_values: HashSet<String>,
    bad_value_count: usize,
    seen: HashSet<String>,
    dup_count: usize,
    format_error: Option<String>,
}

fn non_empty_trimmed(opt: &Option<String>) -> Option<String> {
    opt.as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub fn check_file(path: &Path, ruleset: &RuleSet) -> Result<CheckReport> {
    validate_rules(ruleset)?;

    let col_names: Vec<&str> = ruleset.rules.iter().map(|r| r.column.as_str()).collect();
    let stream = open_batches_projected(path, &col_names)?;
    let schema = stream.schema.clone();

    let mut rule_col_idx = Vec::with_capacity(ruleset.rules.len());
    let mut states = Vec::with_capacity(ruleset.rules.len());
    for rule in &ruleset.rules {
        let idx = schema
            .index_of(&rule.column)
            .map_err(|_| Error::ColumnNotFound(rule.column.clone()))?;
        let dt = schema.field(idx).data_type().clone();
        states.push(ColState {
            is_numeric: is_numeric(&dt),
            dtype: dt,
            nulls: 0,
            nan_count: 0,
            pos_inf_count: 0,
            neg_inf_count: 0,
            min: None,
            max: None,
            bad_values: HashSet::new(),
            bad_value_count: 0,
            seen: HashSet::new(),
            dup_count: 0,
            format_error: None,
        });
        rule_col_idx.push(idx);
    }

    let allowed_sets: Vec<Option<HashSet<&str>>> = ruleset
        .rules
        .iter()
        .map(|r| {
            r.allowed_values
                .as_ref()
                .map(|vals| vals.iter().map(String::as_str).collect())
        })
        .collect();

    let fmt_opts = FormatOptions::default();
    let mut total_rows = 0usize;
    for batch_res in stream {
        let batch = batch_res?;
        let n = batch.num_rows();
        total_rows += n;

        for (ri, rule) in ruleset.rules.iter().enumerate() {
            let col = batch.column(rule_col_idx[ri]);
            let st = &mut states[ri];
            st.nulls += col.null_count();

            let need_minmax = (rule.min.is_some() || rule.max.is_some()) && st.is_numeric;
            if need_minmax {
                for row in 0..n {
                    match extract_num_sample(col.as_ref(), row) {
                        None => {}
                        Some(NumSample::Finite(v)) => {
                            st.min = Some(st.min.map_or(v, |m| m.min(v)));
                            st.max = Some(st.max.map_or(v, |m| m.max(v)));
                        }
                        Some(NumSample::NaN) => st.nan_count += 1,
                        Some(NumSample::PosInf) => st.pos_inf_count += 1,
                        Some(NumSample::NegInf) => st.neg_inf_count += 1,
                    }
                }
            }

            let need_allowed = allowed_sets[ri].is_some();
            let need_unique = rule.unique == Some(true);
            if (need_allowed || need_unique) && st.format_error.is_none() {
                match ArrayFormatter::try_new(col.as_ref(), &fmt_opts) {
                    Ok(formatter) => {
                        for row in 0..n {
                            if col.is_null(row) {
                                continue;
                            }
                            let s = formatter.value(row).to_string();
                            if let Some(allowed) = &allowed_sets[ri] {
                                if !allowed.contains(s.as_str()) {
                                    st.bad_value_count += 1;
                                    if st.bad_values.len() < 5 {
                                        st.bad_values.insert(s.clone());
                                    }
                                }
                            }
                            if need_unique && !st.seen.insert(s) {
                                st.dup_count += 1;
                            }
                        }
                    }
                    Err(e) => {
                        st.format_error = Some(e.to_string());
                    }
                }
            }
        }
    }

    let mut results = Vec::new();
    for (rule, st) in ruleset.rules.iter().zip(states) {
        let severity = rule.severity.unwrap_or_default();
        let rationale = non_empty_trimmed(&rule.rationale);

        if let Some(max_null_pct) = rule.max_null_pct {
            let actual = if total_rows > 0 {
                (st.nulls as f64 / total_rows as f64) * 100.0
            } else {
                0.0
            };
            let passed = actual <= max_null_pct;
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("max_null_pct <= {max_null_pct:.1}%"),
                dimension: rule.dimension.unwrap_or(DqDimension::Completeness),
                severity,
                rationale: rationale.clone(),
                passed,
                detail: format!("actual {actual:.2}% ({} nulls)", st.nulls),
            });
        }

        if let Some(min_bound) = rule.min {
            let (passed, detail) = if !st.is_numeric {
                (false, format!("non-numeric column type ({})", st.dtype))
            } else if st.nan_count > 0 || st.pos_inf_count > 0 || st.neg_inf_count > 0 {
                (
                    false,
                    format!(
                        "non-finite values violate min ({} NaN, {} +Inf, {} -Inf)",
                        st.nan_count, st.pos_inf_count, st.neg_inf_count
                    ),
                )
            } else {
                match st.min {
                    Some(actual) => (actual >= min_bound, format!("actual min {actual}")),
                    None => (true, "all values null".to_string()),
                }
            };
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("min >= {min_bound}"),
                dimension: rule.dimension.unwrap_or(DqDimension::Validity),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if let Some(max_bound) = rule.max {
            let (passed, detail) = if !st.is_numeric {
                (false, format!("non-numeric column type ({})", st.dtype))
            } else if st.nan_count > 0 || st.pos_inf_count > 0 || st.neg_inf_count > 0 {
                (
                    false,
                    format!(
                        "non-finite values violate max ({} NaN, {} +Inf, {} -Inf)",
                        st.nan_count, st.pos_inf_count, st.neg_inf_count
                    ),
                )
            } else {
                match st.max {
                    Some(actual) => (actual <= max_bound, format!("actual max {actual}")),
                    None => (true, "all values null".to_string()),
                }
            };
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("max <= {max_bound}"),
                dimension: rule.dimension.unwrap_or(DqDimension::Validity),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if rule.allowed_values.is_some() {
            let (passed, detail) = if let Some(ref err) = st.format_error {
                (false, format!("unsupported column type for check: {err}"))
            } else if st.bad_value_count == 0 {
                (true, "all values allowed".to_string())
            } else {
                let mut sample: Vec<String> = st.bad_values.into_iter().collect();
                sample.sort();
                (
                    false,
                    format!(
                        "{} disallowed rows (sample: {})",
                        st.bad_value_count,
                        sample
                            .iter()
                            .map(|s| format!("{s:?}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                )
            };
            results.push(RuleResult {
                column: rule.column.clone(),
                check: "allowed_values".to_string(),
                dimension: rule.dimension.unwrap_or(DqDimension::Validity),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if rule.unique == Some(true) {
            let (passed, detail) = if let Some(ref err) = st.format_error {
                (false, format!("unsupported column type for check: {err}"))
            } else if st.dup_count == 0 {
                (true, "all non-null values unique".to_string())
            } else {
                (false, format!("{} duplicate rows found", st.dup_count))
            };
            results.push(RuleResult {
                column: rule.column.clone(),
                check: "unique".to_string(),
                dimension: rule.dimension.unwrap_or(DqDimension::Uniqueness),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }
    }

    let mut dim_counts: BTreeMap<DqDimension, (usize, usize)> = BTreeMap::new();
    for r in &results {
        let entry = dim_counts.entry(r.dimension).or_insert((0, 0));
        if r.passed {
            entry.0 += 1;
        } else {
            entry.1 += 1;
        }
    }
    let dimensions = dim_counts
        .into_iter()
        .map(|(dimension, (passed, failed))| DimensionSummary {
            dimension,
            passed,
            failed,
            status: if failed == 0 {
                "PASS".to_string()
            } else {
                "FAIL".to_string()
            },
        })
        .collect();

    let passed_count = results.iter().filter(|r| r.passed).count();
    let failed_count = results.len() - passed_count;

    Ok(CheckReport {
        path: path.display().to_string(),
        ruleset_name: non_empty_trimmed(&ruleset.name),
        ruleset_version: non_empty_trimmed(&ruleset.version),
        ruleset_description: non_empty_trimmed(&ruleset.description),
        rows: total_rows,
        passed_count,
        failed_count,
        all_passed: failed_count == 0,
        dimensions,
        results,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{DictionaryArray, Int32Array, RecordBatch, StringArray};
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    #[test]
    fn evaluates_null_bounds_allowed_and_unique_rules() {
        let path = std::env::temp_dir().join("dataslice_test_check.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("ccy", DataType::Utf8, false),
            Field::new("lgd", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A", "A", "B"])),
                Arc::new(StringArray::from(vec!["USD", "EUR", "USD "])),
                Arc::new(Float64Array::from(vec![Some(0.2), Some(1.5), None])),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules = RuleSet {
            name: None,
            version: None,
            description: None,
            rules: vec![
                ColumnRule {
                    column: "id".to_string(),
                    max_null_pct: None,
                    min: None,
                    max: None,
                    allowed_values: None,
                    unique: Some(true),
                    dimension: None,
                    severity: None,
                    rationale: None,
                },
                ColumnRule {
                    column: "ccy".to_string(),
                    max_null_pct: None,
                    min: None,
                    max: None,
                    allowed_values: Some(vec!["USD".to_string(), "EUR".to_string()]),
                    unique: None,
                    dimension: None,
                    severity: None,
                    rationale: None,
                },
                ColumnRule {
                    column: "lgd".to_string(),
                    max_null_pct: Some(50.0),
                    min: Some(0.0),
                    max: Some(1.0),
                    allowed_values: None,
                    unique: None,
                    dimension: None,
                    severity: None,
                    rationale: None,
                },
            ],
        };

        let report = check_file(&path, &rules).unwrap();
        assert!(!report.all_passed);
        assert_eq!(report.passed_count, 2); // max_null_pct and min pass
        assert_eq!(report.failed_count, 3); // unique, allowed_values, max fail

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn fails_min_max_on_nan_inf_and_non_numeric_columns() {
        let path = std::env::temp_dir().join("dataslice_test_check_nonfinite.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Float64, false),
            Field::new("dirty", DataType::Utf8, false),
            Field::new(
                "cat",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let keys = Int32Array::from(vec![0, 1, 2]);
        let values = Arc::new(StringArray::from(vec!["USD", "EUR", "BAD"]));
        let dict = DictionaryArray::try_new(keys, values).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![0.5, f64::NAN, f64::NEG_INFINITY])),
                Arc::new(StringArray::from(vec!["1.0", "2.0", "ERR"])),
                Arc::new(dict),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules = RuleSet {
            name: None,
            version: None,
            description: None,
            rules: vec![
                ColumnRule {
                    column: "x".to_string(),
                    max_null_pct: None,
                    min: Some(0.0),
                    max: Some(1.0),
                    allowed_values: None,
                    unique: None,
                    dimension: None,
                    severity: None,
                    rationale: None,
                },
                ColumnRule {
                    column: "dirty".to_string(),
                    max_null_pct: None,
                    min: Some(0.0),
                    max: None,
                    allowed_values: None,
                    unique: None,
                    dimension: None,
                    severity: None,
                    rationale: None,
                },
                ColumnRule {
                    column: "cat".to_string(),
                    max_null_pct: None,
                    min: None,
                    max: None,
                    allowed_values: Some(vec!["USD".to_string(), "EUR".to_string()]),
                    unique: None,
                    dimension: None,
                    severity: None,
                    rationale: None,
                },
            ],
        };
        let report = check_file(&path, &rules).unwrap();
        assert!(!report.all_passed);
        assert_eq!(report.passed_count, 0);
        assert_eq!(report.failed_count, 4);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rejects_unknown_rule_fields() {
        let bad = r#"{"rules":[{"column":"a","max_nulls_pct":1.0}]}"#;
        let parsed: std::result::Result<RuleSet, _> = serde_json::from_str(bad);
        assert!(parsed.is_err());

        let bad_dim = r#"{"rules":[{"column":"a","unique":true,"dimension":"bogus"}]}"#;
        assert!(serde_json::from_str::<RuleSet>(bad_dim).is_err());

        let bad_sev = r#"{"rules":[{"column":"a","unique":true,"severity":"blocker"}]}"#;
        assert!(serde_json::from_str::<RuleSet>(bad_sev).is_err());

        let bad_top = r#"{"title":"x","rules":[{"column":"a","unique":true}]}"#;
        assert!(serde_json::from_str::<RuleSet>(bad_top).is_err());
    }

    #[test]
    fn tracks_metadata_dimension_rollups_and_severity_gating() {
        let path = std::env::temp_dir().join("dataslice_test_check_dims.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("trade_id", DataType::Utf8, false),
            Field::new("lgd", DataType::Float64, true),
            Field::new("note", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["T1", "T2", "T3"])),
                Arc::new(Float64Array::from(vec![Some(0.2), Some(1.4), Some(0.5)])),
                Arc::new(StringArray::from(vec![Some("ok"), None, None])),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let json = r#"{
            "name": "Credit Controls",
            "version": "1.0",
            "description": "Sample DQ ruleset",
            "rules": [
                {
                    "column": "trade_id",
                    "unique": true,
                    "dimension": "uniqueness",
                    "severity": "critical",
                    "rationale": "Primary trade identifier must not duplicate"
                },
                {
                    "column": "lgd",
                    "min": 0.0,
                    "max": 1.0,
                    "dimension": "accuracy",
                    "severity": "high",
                    "rationale": "LGD must lie in [0, 1]"
                },
                {
                    "column": "note",
                    "max_null_pct": 10.0,
                    "severity": "low"
                }
            ]
        }"#;
        let rules: RuleSet = serde_json::from_str(json).unwrap();
        let report = check_file(&path, &rules).unwrap();

        assert_eq!(report.ruleset_name.as_deref(), Some("Credit Controls"));
        assert_eq!(report.ruleset_version.as_deref(), Some("1.0"));
        assert_eq!(
            report.ruleset_description.as_deref(),
            Some("Sample DQ ruleset")
        );
        assert_eq!(report.passed_count, 2); // trade_id unique, lgd min
        assert_eq!(report.failed_count, 2); // lgd max (high), note max_null_pct (low)
        assert!(!report.all_passed);

        assert!(report.has_failure_at_or_above(Severity::Low));
        assert!(report.has_failure_at_or_above(Severity::Medium));
        assert!(report.has_failure_at_or_above(Severity::High));
        assert!(!report.has_failure_at_or_above(Severity::Critical));

        let by_dim = |d: DqDimension| {
            report
                .dimensions
                .iter()
                .find(|s| s.dimension == d)
                .expect("dimension present")
        };
        let comp = by_dim(DqDimension::Completeness);
        assert_eq!(
            (comp.passed, comp.failed, comp.status.as_str()),
            (0, 1, "FAIL")
        );
        let acc = by_dim(DqDimension::Accuracy);
        assert_eq!(
            (acc.passed, acc.failed, acc.status.as_str()),
            (1, 1, "FAIL")
        );
        let uniq = by_dim(DqDimension::Uniqueness);
        assert_eq!(
            (uniq.passed, uniq.failed, uniq.status.as_str()),
            (1, 0, "PASS")
        );

        // Minimal legacy ruleset without metadata still parses and defaults severity to high
        let legacy: RuleSet =
            serde_json::from_str(r#"{"rules":[{"column":"trade_id","unique":true}]}"#).unwrap();
        let legacy_report = check_file(&path, &legacy).unwrap();
        assert_eq!(legacy_report.results[0].dimension, DqDimension::Uniqueness);
        assert_eq!(legacy_report.results[0].severity, Severity::High);
        assert!(legacy_report.ruleset_name.is_none());

        // Blank/whitespace metadata & rationale normalize to None and are omitted from JSON
        let blank: RuleSet = serde_json::from_str(
            r#"{
                "name": "   ",
                "version": "",
                "description": "\t",
                "rules": [{"column":"trade_id","unique":true,"rationale":"  "}]
            }"#,
        )
        .unwrap();
        let blank_report = check_file(&path, &blank).unwrap();
        let val = serde_json::to_value(&blank_report).unwrap();
        assert!(val.get("ruleset_name").is_none());
        assert!(val.get("ruleset_version").is_none());
        assert!(val.get("ruleset_description").is_none());
        assert!(val["results"][0].get("rationale").is_none());

        // Dimension summary ordering is deterministic (enum declaration order)
        let dims: Vec<&str> = report
            .dimensions
            .iter()
            .map(|d| d.dimension.as_str())
            .collect();
        assert_eq!(dims, vec!["completeness", "accuracy", "uniqueness"]);

        // Default Validity inference for min/max/allowed_values + duplicate column rules + remaining variants
        let multi: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {"column": "lgd", "min": 0.0, "max": 2.0},
                    {"column": "lgd", "max_null_pct": 0.0, "dimension": "timeliness", "severity": "medium"},
                    {"column": "note", "allowed_values": ["ok"]},
                    {"column": "trade_id", "unique": true, "dimension": "consistency"},
                    {"column": "note", "max_null_pct": 100.0, "dimension": "stability"}
                ]
            }"#,
        )
        .unwrap();
        let multi_report = check_file(&path, &multi).unwrap();
        assert_eq!(multi_report.results[0].dimension, DqDimension::Validity);
        assert_eq!(multi_report.results[1].dimension, DqDimension::Validity);
        assert_eq!(multi_report.results[2].dimension, DqDimension::Timeliness);
        assert_eq!(multi_report.results[2].severity, Severity::Medium);
        assert_eq!(multi_report.results[3].dimension, DqDimension::Validity);
        assert_eq!(multi_report.results[4].dimension, DqDimension::Consistency);
        assert_eq!(multi_report.results[5].dimension, DqDimension::Stability);

        let _ = std::fs::remove_file(&path);
    }
}
