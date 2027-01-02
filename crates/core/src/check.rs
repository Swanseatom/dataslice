use std::collections::{BTreeMap, HashSet};
use std::io::BufReader;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::arrow_ext::{
    extract_day, extract_epoch_nanos, format_epoch_days, is_numeric, is_temporal, parse_iso_date,
    SECS_PER_DAY,
};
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

/// Typed scalar literal used in [`RowPredicate`] (`when` filter conditions).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum PredicateValue {
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(String),
}

impl PredicateValue {
    fn is_finite_number_or_non_float(&self) -> bool {
        match self {
            PredicateValue::Float(v) => v.is_finite(),
            _ => true,
        }
    }

    fn fmt_display(&self) -> String {
        match self {
            PredicateValue::Bool(b) => b.to_string(),
            PredicateValue::Int(i) => i.to_string(),
            PredicateValue::UInt(u) => u.to_string(),
            PredicateValue::Float(f) => f.to_string(),
            PredicateValue::Str(s) => format!("{s:?}"),
        }
    }
}

/// Declarative row-level filter condition (`when`) restricting which rows a [`ColumnRule`] evaluates.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RowPredicate {
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eq: Option<PredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ne: Option<PredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_null: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gt: Option<PredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gte: Option<PredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lt: Option<PredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lte: Option<PredicateValue>,
}

impl RowPredicate {
    fn has_value_ops(&self) -> bool {
        self.eq.is_some()
            || self.ne.is_some()
            || self.in_values.is_some()
            || self.gt.is_some()
            || self.gte.is_some()
            || self.lt.is_some()
            || self.lte.is_some()
    }

    fn summary_label(&self) -> String {
        let mut parts = Vec::new();
        if let Some(b) = self.is_null {
            parts.push(if b {
                format!("{} is null", self.column)
            } else {
                format!("{} is not null", self.column)
            });
        }
        if let Some(ref v) = self.eq {
            parts.push(format!("{} == {}", self.column, v.fmt_display()));
        }
        if let Some(ref v) = self.ne {
            parts.push(format!("{} != {}", self.column, v.fmt_display()));
        }
        if let Some(ref vals) = self.in_values {
            let joined = vals
                .iter()
                .take(4)
                .map(|s| format!("{s:?}"))
                .collect::<Vec<_>>()
                .join(", ");
            let ellipsis = if vals.len() > 4 { ", …" } else { "" };
            parts.push(format!("{} in [{joined}{ellipsis}]", self.column));
        }
        if let Some(ref v) = self.gt {
            parts.push(format!("{} > {}", self.column, v.fmt_display()));
        }
        if let Some(ref v) = self.gte {
            parts.push(format!("{} >= {}", self.column, v.fmt_display()));
        }
        if let Some(ref v) = self.lt {
            parts.push(format!("{} < {}", self.column, v.fmt_display()));
        }
        if let Some(ref v) = self.lte {
            parts.push(format!("{} <= {}", self.column, v.fmt_display()));
        }
        format!("when {}", parts.join(" && "))
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnRule {
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_null_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_whitespace: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lte_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gte_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_days: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<RowPredicate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_empty_match: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dimension: Option<DqDimension>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<Severity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
}

/// Optional execution settings for [`check_file_with_options`].
#[derive(Debug, Clone, Default)]
pub struct CheckOptions {
    /// Reference Unix epoch day for `max_age_days` timeliness checks (defaults to UTC today).
    pub as_of: Option<i32>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum DimensionStatus {
    Pass,
    Fail,
}

impl DimensionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            DimensionStatus::Pass => "PASS",
            DimensionStatus::Fail => "FAIL",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DimensionSummary {
    pub dimension: DqDimension,
    pub passed: usize,
    pub failed: usize,
    pub status: DimensionStatus,
}

const MAX_FAIL_SAMPLES: usize = 5;
const NS_PER_DAY: i128 = SECS_PER_DAY as i128 * 1_000_000_000;

#[derive(Debug, Clone, Serialize)]
pub struct RuleResult {
    pub column: String,
    pub check: String,
    pub dimension: DqDimension,
    pub severity: Severity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evaluated_rows: Option<usize>,
    pub passed: bool,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub samples: Vec<String>,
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
            || rule.unique == Some(true)
            || rule.no_whitespace == Some(true)
            || rule.pattern.is_some()
            || rule.lte_column.is_some()
            || rule.gte_column.is_some()
            || rule.max_age_days.is_some();
        if !has_any {
            return Err(Error::InvalidRule(format!(
                "column '{}' has no checks configured",
                rule.column
            )));
        }
        if let Some(ref pat) = rule.pattern {
            if pat.is_empty() {
                return Err(Error::InvalidRule(format!(
                    "column '{}' pattern must not be empty",
                    rule.column
                )));
            }
            if let Err(e) = Regex::new(pat) {
                return Err(Error::InvalidRule(format!(
                    "column '{}' has invalid regex pattern '{}': {e}",
                    rule.column, pat
                )));
            }
        }
        if let Some(ref other) = rule.lte_column {
            if other.trim().is_empty() {
                return Err(Error::InvalidRule(format!(
                    "column '{}' lte_column must not be empty",
                    rule.column
                )));
            }
            if other == &rule.column {
                return Err(Error::InvalidRule(format!(
                    "column '{}' lte_column cannot reference itself",
                    rule.column
                )));
            }
        }
        if let Some(ref other) = rule.gte_column {
            if other.trim().is_empty() {
                return Err(Error::InvalidRule(format!(
                    "column '{}' gte_column must not be empty",
                    rule.column
                )));
            }
            if other == &rule.column {
                return Err(Error::InvalidRule(format!(
                    "column '{}' gte_column cannot reference itself",
                    rule.column
                )));
            }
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
        if rule.allow_empty_match.is_some() && rule.when.is_none() {
            return Err(Error::InvalidRule(format!(
                "column '{}' allow_empty_match requires a 'when' predicate",
                rule.column
            )));
        }
        if let Some(ref pred) = rule.when {
            validate_predicate(&rule.column, pred)?;
        }
    }
    Ok(())
}

fn validate_predicate(rule_col: &str, pred: &RowPredicate) -> Result<()> {
    if pred.column.trim().is_empty() {
        return Err(Error::InvalidRule(format!(
            "column '{rule_col}' when.column must not be empty"
        )));
    }
    let has_any = pred.is_null.is_some() || pred.has_value_ops();
    if !has_any {
        return Err(Error::InvalidRule(format!(
            "column '{rule_col}' when predicate on '{}' must specify at least one condition",
            pred.column
        )));
    }
    if pred.is_null == Some(true) && pred.has_value_ops() {
        return Err(Error::InvalidRule(format!(
            "column '{rule_col}' when predicate on '{}' cannot combine is_null: true with value comparisons",
            pred.column
        )));
    }
    if pred.eq.is_some() && pred.ne.is_some() && pred.eq == pred.ne {
        return Err(Error::InvalidRule(format!(
            "column '{rule_col}' when predicate on '{}' has contradictory eq and ne values",
            pred.column
        )));
    }
    if pred.in_values.as_ref().is_some_and(Vec::is_empty) {
        return Err(Error::InvalidRule(format!(
            "column '{rule_col}' when.in_values on '{}' must not be empty",
            pred.column
        )));
    }
    let ops = [
        ("eq", &pred.eq),
        ("ne", &pred.ne),
        ("gt", &pred.gt),
        ("gte", &pred.gte),
        ("lt", &pred.lt),
        ("lte", &pred.lte),
    ];
    for (op, val) in ops {
        if let Some(v) = val {
            if !v.is_finite_number_or_non_float() {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when.{op} on '{}' must be finite",
                    pred.column
                )));
            }
            if matches!(op, "gt" | "gte" | "lt" | "lte") && matches!(v, PredicateValue::Bool(_)) {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when.{op} on '{}' cannot be boolean",
                    pred.column
                )));
            }
        }
    }

    if !pred.has_value_ops() {
        return Ok(());
    }

    // Enforce a single consistent literal family and non-contradictory bounds across all value ops.
    let any_bool = ops
        .iter()
        .any(|(_, v)| matches!(v, Some(PredicateValue::Bool(_))));
    let any_num = ops.iter().any(|(_, v)| {
        matches!(
            v,
            Some(PredicateValue::Int(_) | PredicateValue::UInt(_) | PredicateValue::Float(_))
        )
    });
    let any_str = ops
        .iter()
        .any(|(_, v)| matches!(v, Some(PredicateValue::Str(_))));
    let any_range =
        pred.gt.is_some() || pred.gte.is_some() || pred.lt.is_some() || pred.lte.is_some();

    if usize::from(any_bool) + usize::from(any_num) + usize::from(any_str) > 1 {
        return Err(Error::InvalidRule(format!(
            "column '{rule_col}' when predicate on '{}' mixes incompatible literal types",
            pred.column
        )));
    }

    if any_bool {
        if pred.in_values.is_some() {
            return Err(Error::InvalidRule(format!(
                "column '{rule_col}' when predicate on '{}' cannot combine boolean values with in_values",
                pred.column
            )));
        }
        return Ok(());
    }

    if any_num {
        if pred.in_values.is_some() {
            return Err(Error::InvalidRule(format!(
                "column '{rule_col}' when predicate on '{}' cannot combine numeric values with in_values",
                pred.column
            )));
        }
        let eq = pred.eq.as_ref().and_then(NumBound::from_pred_val);
        let ne = pred.ne.as_ref().and_then(NumBound::from_pred_val);
        let gt = pred.gt.as_ref().and_then(NumBound::from_pred_val);
        let gte = pred.gte.as_ref().and_then(NumBound::from_pred_val);
        let lt = pred.lt.as_ref().and_then(NumBound::from_pred_val);
        let lte = pred.lte.as_ref().and_then(NumBound::from_pred_val);

        if let (Some(e), Some(n)) = (eq, ne) {
            if e.cmp_bound(n) == std::cmp::Ordering::Equal {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when predicate on '{}' has contradictory numeric eq and ne values",
                    pred.column
                )));
            }
        }
        let bad_range = gt.zip(lt).is_some_and(|(lo, hi)| lo.cmp_bound(hi).is_ge())
            || gt.zip(lte).is_some_and(|(lo, hi)| lo.cmp_bound(hi).is_ge())
            || gte.zip(lt).is_some_and(|(lo, hi)| lo.cmp_bound(hi).is_ge())
            || gte
                .zip(lte)
                .is_some_and(|(lo, hi)| lo.cmp_bound(hi).is_gt());
        if bad_range {
            return Err(Error::InvalidRule(format!(
                "column '{rule_col}' when predicate on '{}' has impossible numeric range bounds",
                pred.column
            )));
        }
        if let Some(e) = eq {
            let eq_out = gt.is_some_and(|lo| e.cmp_bound(lo).is_le())
                || gte.is_some_and(|lo| e.cmp_bound(lo).is_lt())
                || lt.is_some_and(|hi| e.cmp_bound(hi).is_ge())
                || lte.is_some_and(|hi| e.cmp_bound(hi).is_gt());
            if eq_out {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when predicate on '{}' has eq value outside range bounds",
                    pred.column
                )));
            }
        }
        return Ok(());
    }

    // Remaining ops use String literals (and/or in_values).
    // If any range operator (gt/gte/lt/lte) is used, literals MUST be valid YYYY-MM-DD dates.
    if any_range {
        let parse_req = |opt: &Option<PredicateValue>, op_name: &str| -> Result<Option<i32>> {
            match opt {
                None => Ok(None),
                Some(PredicateValue::Str(s)) => parse_iso_date(s).map(Some).ok_or_else(|| {
                    Error::InvalidRule(format!(
                        "column '{rule_col}' when.{op_name} value {s:?} on '{}' must be a valid YYYY-MM-DD date",
                        pred.column
                    ))
                }),
                _ => unreachable!(),
            }
        };
        let eq = parse_req(&pred.eq, "eq")?;
        let ne = parse_req(&pred.ne, "ne")?;
        let gt = parse_req(&pred.gt, "gt")?;
        let gte = parse_req(&pred.gte, "gte")?;
        let lt = parse_req(&pred.lt, "lt")?;
        let lte = parse_req(&pred.lte, "lte")?;
        let in_days = match &pred.in_values {
            None => None,
            Some(vals) => {
                let mut set = HashSet::with_capacity(vals.len());
                for s in vals {
                    let d = parse_iso_date(s).ok_or_else(|| {
                        Error::InvalidRule(format!(
                            "column '{rule_col}' when.in_values entry {s:?} on '{}' must be a valid YYYY-MM-DD date",
                            pred.column
                        ))
                    })?;
                    set.insert(d);
                }
                Some(set)
            }
        };
        if let (Some(e), Some(n)) = (eq, ne) {
            if e == n {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when predicate on '{}' has contradictory eq and ne dates",
                    pred.column
                )));
            }
        }
        if let (Some(e), Some(ref set)) = (eq, &in_days) {
            if !set.contains(&e) {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when predicate on '{}' has eq date absent from in_values",
                    pred.column
                )));
            }
        }
        let bad_range = gt.zip(lt).is_some_and(|(lo, hi)| lo >= hi)
            || gt.zip(lte).is_some_and(|(lo, hi)| lo >= hi)
            || gte.zip(lt).is_some_and(|(lo, hi)| lo >= hi)
            || gte.zip(lte).is_some_and(|(lo, hi)| lo > hi);
        if bad_range {
            return Err(Error::InvalidRule(format!(
                "column '{rule_col}' when predicate on '{}' has impossible temporal range bounds",
                pred.column
            )));
        }
        if let Some(e) = eq {
            let eq_out = gt.is_some_and(|lo| e <= lo)
                || gte.is_some_and(|lo| e < lo)
                || lt.is_some_and(|hi| e >= hi)
                || lte.is_some_and(|hi| e > hi);
            if eq_out {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when predicate on '{}' has eq date outside range bounds",
                    pred.column
                )));
            }
        }
        if let Some(ref set) = in_days {
            let any_survives = set.iter().any(|&d| {
                ne.is_none_or(|n| d != n)
                    && gt.is_none_or(|lo| d > lo)
                    && gte.is_none_or(|lo| d >= lo)
                    && lt.is_none_or(|hi| d < hi)
                    && lte.is_none_or(|hi| d <= hi)
            });
            if !any_survives {
                return Err(Error::InvalidRule(format!(
                    "column '{rule_col}' when predicate on '{}' leaves no matching dates in in_values",
                    pred.column
                )));
            }
        }
        return Ok(());
    }

    // String / Temporal without range ops: ensure eq / ne are consistent with in_values.
    if let (Some(PredicateValue::Str(ref eq_s)), Some(ref vals)) = (&pred.eq, &pred.in_values) {
        if !vals.iter().any(|v| v == eq_s) {
            return Err(Error::InvalidRule(format!(
                "column '{rule_col}' when predicate on '{}' has eq value {eq_s:?} absent from in_values",
                pred.column
            )));
        }
    }
    if let (Some(PredicateValue::Str(ref ne_s)), Some(ref vals)) = (&pred.ne, &pred.in_values) {
        if vals.iter().all(|v| v == ne_s) {
            return Err(Error::InvalidRule(format!(
                "column '{rule_col}' when predicate on '{}' excludes every entry in in_values",
                pred.column
            )));
        }
    }
    Ok(())
}

pub fn load_rules(path: &Path) -> Result<RuleSet> {
    const MAX_RULES_BYTES: u64 = 64 * 1_024 * 1_024;
    let (file, meta) = crate::provenance::open_regular_file(path).map_err(|e| {
        Error::Io(std::io::Error::new(
            e.kind(),
            format!("rules '{}': {e}", path.display()),
        ))
    })?;
    if meta.len() > MAX_RULES_BYTES {
        return Err(Error::InvalidRule(format!(
            "rules '{}' ({} bytes) exceeds 64 MiB limit",
            path.display(),
            meta.len()
        )));
    }
    let reader = BufReader::new(file);
    let rules: RuleSet = serde_json::from_reader(reader)?;
    validate_rules(&rules)?;
    Ok(rules)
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

fn today_utc_epoch_day() -> i32 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    (secs / SECS_PER_DAY as u64) as i32
}

struct ColCmpState {
    target_idx: usize,
    target_dtype: DataType,
    violations: usize,
    non_finite: usize,
    incompatible: bool,
    samples: Vec<String>,
}

fn push_sample(buf: &mut Vec<String>, val: String) {
    if buf.len() < MAX_FAIL_SAMPLES && !buf.iter().any(|s| s == &val) {
        buf.push(val);
    }
}

fn fmt_exact_num(v: ExactNum) -> String {
    match v {
        ExactNum::Int(i) => i.to_string(),
        ExactNum::Float(f) => format!("{f}"),
        ExactNum::PosInf => "+Inf".to_string(),
        ExactNum::NegInf => "-Inf".to_string(),
        ExactNum::NaN => "NaN".to_string(),
    }
}

fn fmt_epoch_ns(ns: i128) -> String {
    let Ok(day) = i32::try_from(ns.div_euclid(NS_PER_DAY)) else {
        return format!("{ns}ns");
    };
    let rem_ns = ns.rem_euclid(NS_PER_DAY);
    let date = format_epoch_days(day);
    if rem_ns == 0 {
        date
    } else {
        let secs = rem_ns / 1_000_000_000;
        let sub_ns = rem_ns % 1_000_000_000;
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        let s = secs % 60;
        if sub_ns == 0 {
            format!("{date}T{h:02}:{m:02}:{s:02}Z")
        } else {
            let frac = format!("{sub_ns:09}");
            let frac = frac.trim_end_matches('0');
            format!("{date}T{h:02}:{m:02}:{s:02}.{frac}Z")
        }
    }
}

fn is_string_or_str_dict(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) || matches!(
        dt,
        DataType::Dictionary(_, v)
            if matches!(v.as_ref(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
    )
}

#[derive(Clone, Copy)]
enum ExactNum {
    Int(i128),
    Float(f64),
    PosInf,
    NegInf,
    NaN,
}

fn extract_exact_num(array: &dyn Array, row: usize) -> Option<ExactNum> {
    if array.is_null(row) {
        return None;
    }
    Some(match array.data_type() {
        DataType::Int8 => {
            ExactNum::Int(array.as_any().downcast_ref::<Int8Array>()?.value(row) as i128)
        }
        DataType::Int16 => {
            ExactNum::Int(array.as_any().downcast_ref::<Int16Array>()?.value(row) as i128)
        }
        DataType::Int32 => {
            ExactNum::Int(array.as_any().downcast_ref::<Int32Array>()?.value(row) as i128)
        }
        DataType::Int64 => {
            ExactNum::Int(array.as_any().downcast_ref::<Int64Array>()?.value(row) as i128)
        }
        DataType::UInt8 => {
            ExactNum::Int(array.as_any().downcast_ref::<UInt8Array>()?.value(row) as i128)
        }
        DataType::UInt16 => {
            ExactNum::Int(array.as_any().downcast_ref::<UInt16Array>()?.value(row) as i128)
        }
        DataType::UInt32 => {
            ExactNum::Int(array.as_any().downcast_ref::<UInt32Array>()?.value(row) as i128)
        }
        DataType::UInt64 => {
            ExactNum::Int(array.as_any().downcast_ref::<UInt64Array>()?.value(row) as i128)
        }
        DataType::Float32 => {
            let v = array.as_any().downcast_ref::<Float32Array>()?.value(row) as f64;
            if v.is_nan() {
                ExactNum::NaN
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    ExactNum::PosInf
                } else {
                    ExactNum::NegInf
                }
            } else {
                ExactNum::Float(v)
            }
        }
        DataType::Float64 => {
            let v = array.as_any().downcast_ref::<Float64Array>()?.value(row);
            if v.is_nan() {
                ExactNum::NaN
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    ExactNum::PosInf
                } else {
                    ExactNum::NegInf
                }
            } else {
                ExactNum::Float(v)
            }
        }
        _ => return None,
    })
}

fn cmp_int_float(i: i128, f: f64) -> std::cmp::Ordering {
    const MIN_I64_F64: f64 = -9_223_372_036_854_775_808.0; // -2^63 (exact)
    const TWO_POW_64_F64: f64 = 18_446_744_073_709_551_616.0; // 2^64 (exact)
    if f < MIN_I64_F64 {
        std::cmp::Ordering::Greater
    } else if f >= TWO_POW_64_F64 {
        std::cmp::Ordering::Less
    } else {
        let fl = f.floor();
        let fi = fl as i128;
        match i.cmp(&fi) {
            std::cmp::Ordering::Equal if f > fl => std::cmp::Ordering::Less,
            ord => ord,
        }
    }
}

fn eval_cross_col(
    left: &dyn Array,
    right: &dyn Array,
    n: usize,
    mask: Option<&[bool]>,
    cmp: fn(std::cmp::Ordering) -> bool,
    st: &mut ColCmpState,
) {
    let left_is_num = is_numeric(left.data_type());
    let right_is_num = is_numeric(right.data_type());
    let left_is_temp = is_temporal(left.data_type());
    let right_is_temp = is_temporal(right.data_type());
    if !(left_is_num && right_is_num) && !(left_is_temp && right_is_temp) {
        st.incompatible = true;
        return;
    }
    let left_nulls = left.logical_nulls();
    let right_nulls = right.logical_nulls();
    for row in 0..n {
        if mask.is_some_and(|m| !m[row]) {
            continue;
        }
        if left_nulls.as_ref().is_some_and(|nb| nb.is_null(row))
            || right_nulls.as_ref().is_some_and(|nb| nb.is_null(row))
        {
            continue;
        }
        if left_is_num {
            match (extract_exact_num(left, row), extract_exact_num(right, row)) {
                (Some(ExactNum::Int(a)), Some(ExactNum::Int(b))) => {
                    if !cmp(a.cmp(&b)) {
                        st.violations += 1;
                        if st.samples.len() < MAX_FAIL_SAMPLES {
                            push_sample(&mut st.samples, format!("({a}, {b})"));
                        }
                    }
                }
                (Some(ExactNum::Float(a)), Some(ExactNum::Float(b))) => match a.partial_cmp(&b) {
                    Some(ord) if cmp(ord) => {}
                    _ => {
                        st.violations += 1;
                        if st.samples.len() < MAX_FAIL_SAMPLES {
                            push_sample(&mut st.samples, format!("({a}, {b})"));
                        }
                    }
                },
                (Some(ExactNum::Int(i)), Some(ExactNum::Float(f))) => {
                    if !cmp(cmp_int_float(i, f)) {
                        st.violations += 1;
                        if st.samples.len() < MAX_FAIL_SAMPLES {
                            push_sample(&mut st.samples, format!("({i}, {f})"));
                        }
                    }
                }
                (Some(ExactNum::Float(f)), Some(ExactNum::Int(i))) => {
                    if !cmp(cmp_int_float(i, f).reverse()) {
                        st.violations += 1;
                        if st.samples.len() < MAX_FAIL_SAMPLES {
                            push_sample(&mut st.samples, format!("({f}, {i})"));
                        }
                    }
                }
                (Some(a), Some(b)) => {
                    st.non_finite += 1;
                    if st.samples.len() < MAX_FAIL_SAMPLES {
                        push_sample(
                            &mut st.samples,
                            format!("({}, {})", fmt_exact_num(a), fmt_exact_num(b)),
                        );
                    }
                }
                _ => {}
            }
        } else if let (Some(a), Some(b)) = (
            extract_epoch_nanos(left, row),
            extract_epoch_nanos(right, row),
        ) {
            if !cmp(a.cmp(&b)) {
                st.violations += 1;
                if st.samples.len() < MAX_FAIL_SAMPLES {
                    push_sample(
                        &mut st.samples,
                        format!("({}, {})", fmt_epoch_ns(a), fmt_epoch_ns(b)),
                    );
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum NumBound {
    Int(i128),
    Float(f64),
}

impl NumBound {
    fn from_pred_val(v: &PredicateValue) -> Option<Self> {
        match v {
            PredicateValue::Int(i) => Some(NumBound::Int(*i as i128)),
            PredicateValue::UInt(u) => Some(NumBound::Int(*u as i128)),
            PredicateValue::Float(f) if f.is_finite() => Some(NumBound::Float(*f)),
            _ => None,
        }
    }

    fn cmp_bound(self, other: Self) -> std::cmp::Ordering {
        match (self, other) {
            (NumBound::Int(a), NumBound::Int(b)) => a.cmp(&b),
            (NumBound::Float(a), NumBound::Float(b)) => {
                a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal)
            }
            (NumBound::Int(i), NumBound::Float(f)) => cmp_int_float(i, f),
            (NumBound::Float(f), NumBound::Int(i)) => cmp_int_float(i, f).reverse(),
        }
    }

    /// Compare `actual` row value against `self` bound (`actual.cmp(&bound)`).
    fn cmp_exact(&self, actual: ExactNum) -> Option<std::cmp::Ordering> {
        match (actual, *self) {
            (ExactNum::NaN, _) => None,
            (ExactNum::PosInf, _) => Some(std::cmp::Ordering::Greater),
            (ExactNum::NegInf, _) => Some(std::cmp::Ordering::Less),
            (ExactNum::Int(a), NumBound::Int(b)) => Some(a.cmp(&b)),
            (ExactNum::Float(a), NumBound::Float(b)) => a.partial_cmp(&b),
            (ExactNum::Int(i), NumBound::Float(f)) => Some(cmp_int_float(i, f)),
            (ExactNum::Float(f), NumBound::Int(i)) => Some(cmp_int_float(i, f).reverse()),
        }
    }
}

enum CompiledWhenKind {
    NullOnly(bool),
    Numeric {
        eq: Option<NumBound>,
        ne: Option<NumBound>,
        gt: Option<NumBound>,
        gte: Option<NumBound>,
        lt: Option<NumBound>,
        lte: Option<NumBound>,
    },
    Temporal {
        eq: Option<i32>,
        ne: Option<i32>,
        in_days: Option<HashSet<i32>>,
        gt: Option<i32>,
        gte: Option<i32>,
        lt: Option<i32>,
        lte: Option<i32>,
    },
    Boolean {
        eq: Option<bool>,
        ne: Option<bool>,
    },
    Str {
        eq: Option<String>,
        ne: Option<String>,
        in_set: Option<HashSet<String>>,
    },
}

enum CompiledWhen {
    Ready {
        col_idx: usize,
        kind: CompiledWhenKind,
    },
    Incompatible(String),
}

fn compile_when(pred: &RowPredicate, col_idx: usize, dt: &DataType) -> CompiledWhen {
    if !pred.has_value_ops() {
        return CompiledWhen::Ready {
            col_idx,
            kind: CompiledWhenKind::NullOnly(pred.is_null.unwrap_or(false)),
        };
    }

    if is_numeric(dt) {
        if pred.in_values.is_some() {
            return CompiledWhen::Incompatible(format!(
                "when.in_values is not supported on numeric column '{}' ({dt})",
                pred.column
            ));
        }
        let conv = |opt: &Option<PredicateValue>,
                    name: &str|
         -> std::result::Result<Option<NumBound>, String> {
            match opt {
                None => Ok(None),
                Some(v) => NumBound::from_pred_val(v).map(Some).ok_or_else(|| {
                    format!(
                        "when.{name} value {} is incompatible with numeric column '{}' ({dt})",
                        v.fmt_display(),
                        pred.column
                    )
                }),
            }
        };
        let res = (|| {
            Ok(CompiledWhenKind::Numeric {
                eq: conv(&pred.eq, "eq")?,
                ne: conv(&pred.ne, "ne")?,
                gt: conv(&pred.gt, "gt")?,
                gte: conv(&pred.gte, "gte")?,
                lt: conv(&pred.lt, "lt")?,
                lte: conv(&pred.lte, "lte")?,
            })
        })();
        return match res {
            Ok(kind) => CompiledWhen::Ready { col_idx, kind },
            Err(msg) => CompiledWhen::Incompatible(msg),
        };
    }

    if is_temporal(dt) {
        let conv_day = |opt: &Option<PredicateValue>,
                        name: &str|
         -> std::result::Result<Option<i32>, String> {
            match opt {
                None => Ok(None),
                Some(PredicateValue::Str(s)) => parse_iso_date(s).map(Some).ok_or_else(|| {
                    format!(
                        "when.{name} value {s:?} is not a valid YYYY-MM-DD date for temporal column '{}'",
                        pred.column
                    )
                }),
                Some(v) => Err(format!(
                    "when.{name} value {} is incompatible with temporal column '{}' ({dt}); expected YYYY-MM-DD string",
                    v.fmt_display(),
                    pred.column
                )),
            }
        };
        let in_days = match &pred.in_values {
            None => Ok(None),
            Some(vals) => {
                let mut set = HashSet::with_capacity(vals.len());
                let mut bad = None;
                for s in vals {
                    match parse_iso_date(s) {
                        Some(d) => {
                            set.insert(d);
                        }
                        None => {
                            bad = Some(format!(
                                "when.in_values entry {s:?} is not a valid YYYY-MM-DD date for temporal column '{}'",
                                pred.column
                            ));
                            break;
                        }
                    }
                }
                match bad {
                    Some(e) => Err(e),
                    None => Ok(Some(set)),
                }
            }
        };
        let res = (|| {
            Ok(CompiledWhenKind::Temporal {
                eq: conv_day(&pred.eq, "eq")?,
                ne: conv_day(&pred.ne, "ne")?,
                in_days: in_days?,
                gt: conv_day(&pred.gt, "gt")?,
                gte: conv_day(&pred.gte, "gte")?,
                lt: conv_day(&pred.lt, "lt")?,
                lte: conv_day(&pred.lte, "lte")?,
            })
        })();
        return match res {
            Ok(kind) => CompiledWhen::Ready { col_idx, kind },
            Err(msg) => CompiledWhen::Incompatible(msg),
        };
    }

    if *dt == DataType::Boolean {
        if pred.in_values.is_some()
            || pred.gt.is_some()
            || pred.gte.is_some()
            || pred.lt.is_some()
            || pred.lte.is_some()
        {
            return CompiledWhen::Incompatible(format!(
                "boolean column '{}' only supports eq, ne, or is_null in 'when'",
                pred.column
            ));
        }
        let conv_bool = |opt: &Option<PredicateValue>,
                         name: &str|
         -> std::result::Result<Option<bool>, String> {
            match opt {
                None => Ok(None),
                Some(PredicateValue::Bool(b)) => Ok(Some(*b)),
                Some(v) => Err(format!(
                    "when.{name} value {} is incompatible with boolean column '{}'",
                    v.fmt_display(),
                    pred.column
                )),
            }
        };
        let res = (|| {
            Ok(CompiledWhenKind::Boolean {
                eq: conv_bool(&pred.eq, "eq")?,
                ne: conv_bool(&pred.ne, "ne")?,
            })
        })();
        return match res {
            Ok(kind) => CompiledWhen::Ready { col_idx, kind },
            Err(msg) => CompiledWhen::Incompatible(msg),
        };
    }

    if is_string_or_str_dict(dt) {
        if pred.gt.is_some() || pred.gte.is_some() || pred.lt.is_some() || pred.lte.is_some() {
            return CompiledWhen::Incompatible(format!(
                "range operators (gt/gte/lt/lte) are not supported on string column '{}' ({dt})",
                pred.column
            ));
        }
        let conv_str = |opt: &Option<PredicateValue>,
                        name: &str|
         -> std::result::Result<Option<String>, String> {
            match opt {
                None => Ok(None),
                Some(PredicateValue::Str(s)) => Ok(Some(s.clone())),
                Some(v) => Err(format!(
                    "when.{name} value {} is incompatible with string column '{}' ({dt})",
                    v.fmt_display(),
                    pred.column
                )),
            }
        };
        let res = (|| {
            Ok(CompiledWhenKind::Str {
                eq: conv_str(&pred.eq, "eq")?,
                ne: conv_str(&pred.ne, "ne")?,
                in_set: pred
                    .in_values
                    .as_ref()
                    .map(|vals| vals.iter().cloned().collect()),
            })
        })();
        return match res {
            Ok(kind) => CompiledWhen::Ready { col_idx, kind },
            Err(msg) => CompiledWhen::Incompatible(msg),
        };
    }

    CompiledWhen::Incompatible(format!(
        "unsupported column type ({dt}) for 'when' predicate on '{}'",
        pred.column
    ))
}

fn eval_when_batch(
    kind: &CompiledWhenKind,
    array: &dyn Array,
    n: usize,
    fmt_opts: &FormatOptions<'_>,
    mask_out: &mut Vec<bool>,
) -> std::result::Result<usize, String> {
    mask_out.clear();
    mask_out.resize(n, false);
    let mut matched = 0usize;

    let logical_nulls = array.logical_nulls();
    let is_row_null = |r: usize| logical_nulls.as_ref().is_some_and(|nb| nb.is_null(r));

    match kind {
        CompiledWhenKind::NullOnly(want_null) => {
            for (row, slot) in mask_out.iter_mut().enumerate().take(n) {
                let ok = is_row_null(row) == *want_null;
                *slot = ok;
                matched += usize::from(ok);
            }
        }
        CompiledWhenKind::Numeric {
            eq,
            ne,
            gt,
            gte,
            lt,
            lte,
        } => {
            for (row, slot) in mask_out.iter_mut().enumerate().take(n) {
                if is_row_null(row) {
                    continue;
                }
                let Some(val) = extract_exact_num(array, row) else {
                    continue;
                };
                if matches!(val, ExactNum::NaN) {
                    continue;
                }
                let ok = eq.is_none_or(|b| b.cmp_exact(val) == Some(std::cmp::Ordering::Equal))
                    && ne.is_none_or(|b| b.cmp_exact(val) != Some(std::cmp::Ordering::Equal))
                    && gt.is_none_or(|b| b.cmp_exact(val) == Some(std::cmp::Ordering::Greater))
                    && gte.is_none_or(|b| b.cmp_exact(val).is_some_and(|o| o.is_ge()))
                    && lt.is_none_or(|b| b.cmp_exact(val) == Some(std::cmp::Ordering::Less))
                    && lte.is_none_or(|b| b.cmp_exact(val).is_some_and(|o| o.is_le()));
                *slot = ok;
                matched += usize::from(ok);
            }
        }
        CompiledWhenKind::Temporal {
            eq,
            ne,
            in_days,
            gt,
            gte,
            lt,
            lte,
        } => {
            for (row, slot) in mask_out.iter_mut().enumerate().take(n) {
                if is_row_null(row) {
                    continue;
                }
                let Some(day) = extract_day(array, row) else {
                    continue;
                };
                let ok = eq.is_none_or(|d| day == d)
                    && ne.is_none_or(|d| day != d)
                    && in_days.as_ref().is_none_or(|set| set.contains(&day))
                    && gt.is_none_or(|d| day > d)
                    && gte.is_none_or(|d| day >= d)
                    && lt.is_none_or(|d| day < d)
                    && lte.is_none_or(|d| day <= d);
                *slot = ok;
                matched += usize::from(ok);
            }
        }
        CompiledWhenKind::Boolean { eq, ne } => {
            let Some(ba) = array.as_any().downcast_ref::<BooleanArray>() else {
                return Err("failed to downcast BooleanArray".to_string());
            };
            for (row, slot) in mask_out.iter_mut().enumerate().take(n) {
                if is_row_null(row) {
                    continue;
                }
                let v = ba.value(row);
                let ok = eq.is_none_or(|b| v == b) && ne.is_none_or(|b| v != b);
                *slot = ok;
                matched += usize::from(ok);
            }
        }
        CompiledWhenKind::Str { eq, ne, in_set } => {
            let formatter = ArrayFormatter::try_new(array, fmt_opts).map_err(|e| e.to_string())?;
            for (row, slot) in mask_out.iter_mut().enumerate().take(n) {
                if is_row_null(row) {
                    continue;
                }
                let s = formatter.value(row).to_string();
                let ok = eq.as_deref().is_none_or(|v| s == v)
                    && ne.as_deref().is_none_or(|v| s != v)
                    && in_set.as_ref().is_none_or(|set| set.contains(s.as_str()));
                *slot = ok;
                matched += usize::from(ok);
            }
        }
    }
    Ok(matched)
}

struct ColState {
    dtype: DataType,
    is_numeric: bool,
    is_temporal: bool,
    nulls: usize,
    nan_count: usize,
    pos_inf_count: usize,
    neg_inf_count: usize,
    min: Option<f64>,
    max: Option<f64>,
    min_samples: Vec<String>,
    max_samples: Vec<String>,
    max_day: Option<i32>,
    bad_values: HashSet<String>,
    bad_value_count: usize,
    ws_values: HashSet<String>,
    ws_count: usize,
    pat_values: HashSet<String>,
    pat_count: usize,
    seen: HashSet<String>,
    dup_samples: HashSet<String>,
    dup_count: usize,
    format_error: Option<String>,
    lte_state: Option<ColCmpState>,
    gte_state: Option<ColCmpState>,
    when_compiled: Option<CompiledWhen>,
    when_error: Option<String>,
    matched_rows: usize,
}

fn non_empty_trimmed(opt: &Option<String>) -> Option<String> {
    opt.as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub fn check_file(path: &Path, ruleset: &RuleSet) -> Result<CheckReport> {
    check_file_with_options(path, ruleset, &CheckOptions::default())
}

pub fn check_file_with_options(
    path: &Path,
    ruleset: &RuleSet,
    options: &CheckOptions,
) -> Result<CheckReport> {
    validate_rules(ruleset)?;

    let mut col_names: Vec<&str> = Vec::with_capacity(ruleset.rules.len());
    for r in &ruleset.rules {
        col_names.push(r.column.as_str());
        if let Some(ref other) = r.lte_column {
            col_names.push(other.as_str());
        }
        if let Some(ref other) = r.gte_column {
            col_names.push(other.as_str());
        }
        if let Some(ref pred) = r.when {
            col_names.push(pred.column.as_str());
        }
    }
    let stream = open_batches_projected(path, &col_names)?;
    let schema = stream.schema.clone();

    let fmt_opts = FormatOptions::default();
    let mut rule_col_idx = Vec::with_capacity(ruleset.rules.len());
    let mut states = Vec::with_capacity(ruleset.rules.len());
    for rule in &ruleset.rules {
        let idx = schema
            .index_of(&rule.column)
            .map_err(|_| Error::ColumnNotFound(rule.column.clone()))?;
        let dt = schema.field(idx).data_type().clone();
        let lte_state = match rule.lte_column {
            Some(ref other) => {
                let tidx = schema
                    .index_of(other)
                    .map_err(|_| Error::ColumnNotFound(other.clone()))?;
                let tdt = schema.field(tidx).data_type().clone();
                let compat = (is_numeric(&dt) && is_numeric(&tdt))
                    || (is_temporal(&dt) && is_temporal(&tdt));
                Some(ColCmpState {
                    target_idx: tidx,
                    target_dtype: tdt,
                    violations: 0,
                    non_finite: 0,
                    incompatible: !compat,
                    samples: Vec::new(),
                })
            }
            None => None,
        };
        let gte_state = match rule.gte_column {
            Some(ref other) => {
                let tidx = schema
                    .index_of(other)
                    .map_err(|_| Error::ColumnNotFound(other.clone()))?;
                let tdt = schema.field(tidx).data_type().clone();
                let compat = (is_numeric(&dt) && is_numeric(&tdt))
                    || (is_temporal(&dt) && is_temporal(&tdt));
                Some(ColCmpState {
                    target_idx: tidx,
                    target_dtype: tdt,
                    violations: 0,
                    non_finite: 0,
                    incompatible: !compat,
                    samples: Vec::new(),
                })
            }
            None => None,
        };
        let (when_compiled, when_error) = match rule.when {
            Some(ref pred) => {
                let widx = schema
                    .index_of(&pred.column)
                    .map_err(|_| Error::ColumnNotFound(pred.column.clone()))?;
                let wdt = schema.field(widx).data_type().clone();
                match compile_when(pred, widx, &wdt) {
                    CompiledWhen::Incompatible(msg) => {
                        (None, Some(format!("incompatible 'when' predicate: {msg}")))
                    }
                    ready => (Some(ready), None),
                }
            }
            None => (None, None),
        };
        let need_fmt = rule.allowed_values.is_some()
            || rule.unique == Some(true)
            || rule.no_whitespace == Some(true)
            || rule.pattern.is_some();
        let format_error = if need_fmt {
            let empty_arr = arrow::array::new_empty_array(&dt);
            ArrayFormatter::try_new(empty_arr.as_ref(), &fmt_opts)
                .err()
                .map(|e| e.to_string())
        } else {
            None
        };
        states.push(ColState {
            is_numeric: is_numeric(&dt),
            is_temporal: is_temporal(&dt),
            dtype: dt,
            nulls: 0,
            nan_count: 0,
            pos_inf_count: 0,
            neg_inf_count: 0,
            min: None,
            max: None,
            min_samples: Vec::new(),
            max_samples: Vec::new(),
            max_day: None,
            bad_values: HashSet::new(),
            bad_value_count: 0,
            ws_values: HashSet::new(),
            ws_count: 0,
            pat_values: HashSet::new(),
            pat_count: 0,
            seen: HashSet::new(),
            dup_samples: HashSet::new(),
            dup_count: 0,
            format_error,
            lte_state,
            gte_state,
            when_compiled,
            when_error,
            matched_rows: 0,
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
    let mut compiled_regexes: Vec<Option<Regex>> = Vec::with_capacity(ruleset.rules.len());
    for r in &ruleset.rules {
        let compiled = match r.pattern.as_deref() {
            Some(p) => Some(Regex::new(p).map_err(|e| {
                Error::InvalidRule(format!(
                    "column '{}' has invalid regex pattern '{p}': {e}",
                    r.column
                ))
            })?),
            None => None,
        };
        compiled_regexes.push(compiled);
    }

    let mut mask_buf: Vec<bool> = Vec::new();
    let mut total_rows = 0usize;
    for batch_res in stream {
        let batch = batch_res?;
        let n = batch.num_rows();
        total_rows += n;

        for (ri, rule) in ruleset.rules.iter().enumerate() {
            let col = batch.column(rule_col_idx[ri]);
            let st = &mut states[ri];

            if st.when_error.is_some() {
                continue;
            }
            let active_mask: Option<&[bool]> =
                if let Some(CompiledWhen::Ready { col_idx, ref kind }) = st.when_compiled {
                    let when_col = batch.column(col_idx);
                    match eval_when_batch(kind, when_col.as_ref(), n, &fmt_opts, &mut mask_buf) {
                        Ok(matched) => {
                            st.matched_rows += matched;
                            if matched == 0 {
                                continue;
                            }
                            Some(mask_buf.as_slice())
                        }
                        Err(e) => {
                            st.when_error =
                                Some(format!("failed to evaluate 'when' predicate: {e}"));
                            continue;
                        }
                    }
                } else {
                    None
                };

            let col_nulls = col.logical_nulls();
            let is_col_null = |r: usize| col_nulls.as_ref().is_some_and(|nb| nb.is_null(r));
            if let Some(m) = active_mask {
                for (row, &keep) in m.iter().enumerate().take(n) {
                    if keep && is_col_null(row) {
                        st.nulls += 1;
                    }
                }
            } else {
                st.nulls += col.logical_null_count();
            }

            let need_minmax = (rule.min.is_some() || rule.max.is_some()) && st.is_numeric;
            if need_minmax {
                for row in 0..n {
                    if active_mask.is_some_and(|m| !m[row]) {
                        continue;
                    }
                    match extract_num_sample(col.as_ref(), row) {
                        None => {}
                        Some(NumSample::Finite(v)) => {
                            st.min = Some(st.min.map_or(v, |m| m.min(v)));
                            st.max = Some(st.max.map_or(v, |m| m.max(v)));
                            if let Some(lo) = rule.min {
                                if v < lo && st.min_samples.len() < MAX_FAIL_SAMPLES {
                                    push_sample(&mut st.min_samples, format!("{v}"));
                                }
                            }
                            if let Some(hi) = rule.max {
                                if v > hi && st.max_samples.len() < MAX_FAIL_SAMPLES {
                                    push_sample(&mut st.max_samples, format!("{v}"));
                                }
                            }
                        }
                        Some(NumSample::NaN) => {
                            st.nan_count += 1;
                            if rule.min.is_some() {
                                push_sample(&mut st.min_samples, "NaN".to_string());
                            }
                            if rule.max.is_some() {
                                push_sample(&mut st.max_samples, "NaN".to_string());
                            }
                        }
                        Some(NumSample::PosInf) => {
                            st.pos_inf_count += 1;
                            if rule.min.is_some() {
                                push_sample(&mut st.min_samples, "+Inf".to_string());
                            }
                            if rule.max.is_some() {
                                push_sample(&mut st.max_samples, "+Inf".to_string());
                            }
                        }
                        Some(NumSample::NegInf) => {
                            st.neg_inf_count += 1;
                            if rule.min.is_some() {
                                push_sample(&mut st.min_samples, "-Inf".to_string());
                            }
                            if rule.max.is_some() {
                                push_sample(&mut st.max_samples, "-Inf".to_string());
                            }
                        }
                    }
                }
            }

            if rule.max_age_days.is_some() && st.is_temporal {
                for row in 0..n {
                    if active_mask.is_some_and(|m| !m[row]) {
                        continue;
                    }
                    if let Some(d) = extract_day(col.as_ref(), row) {
                        st.max_day = Some(st.max_day.map_or(d, |m| m.max(d)));
                    }
                }
            }

            if let Some(ref mut lte_st) = st.lte_state {
                if !lte_st.incompatible {
                    let right = batch.column(lte_st.target_idx);
                    eval_cross_col(
                        col.as_ref(),
                        right.as_ref(),
                        n,
                        active_mask,
                        |o| o.is_le(),
                        lte_st,
                    );
                }
            }

            if let Some(ref mut gte_st) = st.gte_state {
                if !gte_st.incompatible {
                    let right = batch.column(gte_st.target_idx);
                    eval_cross_col(
                        col.as_ref(),
                        right.as_ref(),
                        n,
                        active_mask,
                        |o| o.is_ge(),
                        gte_st,
                    );
                }
            }

            let need_allowed = allowed_sets[ri].is_some();
            let need_unique = rule.unique == Some(true);
            let need_ws = rule.no_whitespace == Some(true);
            let need_pat = compiled_regexes[ri].is_some();
            if (need_allowed || need_unique || need_ws || need_pat) && st.format_error.is_none() {
                match ArrayFormatter::try_new(col.as_ref(), &fmt_opts) {
                    Ok(formatter) => {
                        for row in 0..n {
                            if active_mask.is_some_and(|m| !m[row]) || is_col_null(row) {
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
                            if need_ws && s.trim() != s {
                                st.ws_count += 1;
                                if st.ws_values.len() < 5 {
                                    st.ws_values.insert(s.clone());
                                }
                            }
                            if let Some(ref re) = compiled_regexes[ri] {
                                if !re.is_match(&s) {
                                    st.pat_count += 1;
                                    if st.pat_values.len() < 5 {
                                        st.pat_values.insert(s.clone());
                                    }
                                }
                            }
                            if need_unique {
                                if st.dup_samples.len() < MAX_FAIL_SAMPLES {
                                    if st.seen.contains(&s) {
                                        st.dup_count += 1;
                                        st.dup_samples.insert(s);
                                    } else {
                                        st.seen.insert(s);
                                    }
                                } else if !st.seen.insert(s) {
                                    st.dup_count += 1;
                                }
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

    let as_of_day = options.as_of.unwrap_or_else(today_utc_epoch_day);
    let mut results = Vec::new();
    for (rule, st) in ruleset.rules.iter().zip(states) {
        let severity = rule.severity.unwrap_or_default();
        let rationale = non_empty_trimmed(&rule.rationale);
        let when_suffix = rule
            .when
            .as_ref()
            .map(|w| format!(" [{}]", w.summary_label()))
            .unwrap_or_default();
        let evaluated_rows = if st.when_error.is_some() {
            None
        } else {
            rule.when.as_ref().map(|_| st.matched_rows)
        };
        let denom_rows = if rule.when.is_some() {
            st.matched_rows
        } else {
            total_rows
        };

        let empty_match_override: Option<(bool, String)> =
            if st.when_error.is_none() && rule.when.is_some() && st.matched_rows == 0 {
                if rule.allow_empty_match == Some(true) {
                    Some((
                        true,
                        "0 rows matched 'when' predicate (allowed by allow_empty_match)"
                            .to_string(),
                    ))
                } else {
                    Some((
                    false,
                    "0 rows matched 'when' predicate (set allow_empty_match: true if intentional)"
                        .to_string(),
                ))
                }
            } else {
                None
            };

        let mut push_res = |check_base: String,
                            default_dim: DqDimension,
                            schema_err: Option<String>,
                            normal: (bool, String),
                            raw_samples: Vec<String>| {
            let (passed, detail, samples) = if let Some(ref err) = st.when_error {
                (false, err.clone(), Vec::new())
            } else if let Some(err) = schema_err {
                (false, err, Vec::new())
            } else if let Some((p, ref d)) = empty_match_override {
                (p, d.clone(), Vec::new())
            } else if rule.when.is_some() {
                (
                    normal.0,
                    format!("{} [{} matched rows]", normal.1, st.matched_rows),
                    if normal.0 { Vec::new() } else { raw_samples },
                )
            } else {
                (
                    normal.0,
                    normal.1,
                    if normal.0 { Vec::new() } else { raw_samples },
                )
            };
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("{check_base}{when_suffix}"),
                dimension: rule.dimension.unwrap_or(default_dim),
                severity,
                rationale: rationale.clone(),
                evaluated_rows,
                passed,
                detail,
                samples,
            });
        };

        if let Some(max_null_pct) = rule.max_null_pct {
            let actual = if denom_rows > 0 {
                (st.nulls as f64 / denom_rows as f64) * 100.0
            } else {
                0.0
            };
            push_res(
                format!("max_null_pct <= {max_null_pct:.1}%"),
                DqDimension::Completeness,
                None,
                (
                    actual <= max_null_pct,
                    format!("actual {actual:.2}% ({} nulls)", st.nulls),
                ),
                Vec::new(),
            );
        }

        if let Some(min_bound) = rule.min {
            let schema_err =
                (!st.is_numeric).then(|| format!("non-numeric column type ({})", st.dtype));
            let normal = if st.nan_count > 0 || st.pos_inf_count > 0 || st.neg_inf_count > 0 {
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
            push_res(
                format!("min >= {min_bound}"),
                DqDimension::Validity,
                schema_err,
                normal,
                st.min_samples,
            );
        }

        if let Some(max_bound) = rule.max {
            let schema_err =
                (!st.is_numeric).then(|| format!("non-numeric column type ({})", st.dtype));
            let normal = if st.nan_count > 0 || st.pos_inf_count > 0 || st.neg_inf_count > 0 {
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
            push_res(
                format!("max <= {max_bound}"),
                DqDimension::Validity,
                schema_err,
                normal,
                st.max_samples,
            );
        }

        if rule.allowed_values.is_some() {
            let schema_err = st
                .format_error
                .as_ref()
                .map(|err| format!("unsupported column type for check: {err}"));
            let mut sample: Vec<String> = st.bad_values.into_iter().collect();
            sample.sort();
            let normal = if st.bad_value_count == 0 {
                (true, "all values allowed".to_string())
            } else {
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
            push_res(
                "allowed_values".to_string(),
                DqDimension::Validity,
                schema_err,
                normal,
                sample,
            );
        }

        if rule.unique == Some(true) {
            let schema_err = st
                .format_error
                .as_ref()
                .map(|err| format!("unsupported column type for check: {err}"));
            let mut sample: Vec<String> = st.dup_samples.into_iter().collect();
            sample.sort();
            let normal = if st.dup_count == 0 {
                (true, "all non-null values unique".to_string())
            } else {
                (false, format!("{} duplicate rows found", st.dup_count))
            };
            push_res(
                "unique".to_string(),
                DqDimension::Uniqueness,
                schema_err,
                normal,
                sample,
            );
        }

        if rule.no_whitespace == Some(true) {
            let schema_err = st
                .format_error
                .as_ref()
                .map(|err| format!("unsupported column type for check: {err}"));
            let mut sample: Vec<String> = st.ws_values.into_iter().collect();
            sample.sort();
            let normal = if st.ws_count == 0 {
                (true, "no leading/trailing whitespace".to_string())
            } else {
                (
                    false,
                    format!(
                        "{} rows with leading/trailing whitespace (sample: {})",
                        st.ws_count,
                        sample
                            .iter()
                            .map(|s| format!("{s:?}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                )
            };
            push_res(
                "no_whitespace".to_string(),
                DqDimension::Validity,
                schema_err,
                normal,
                sample,
            );
        }

        if let Some(ref pat) = rule.pattern {
            let schema_err = st
                .format_error
                .as_ref()
                .map(|err| format!("unsupported column type for check: {err}"));
            let mut sample: Vec<String> = st.pat_values.into_iter().collect();
            sample.sort();
            let normal = if st.pat_count == 0 {
                (true, "all non-null values match pattern".to_string())
            } else {
                (
                    false,
                    format!(
                        "{} non-matching rows (sample: {})",
                        st.pat_count,
                        sample
                            .iter()
                            .map(|s| format!("{s:?}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                )
            };
            push_res(
                format!("pattern /{pat}/"),
                DqDimension::Validity,
                schema_err,
                normal,
                sample,
            );
        }

        if let (Some(ref other), Some(ref lte_st)) = (&rule.lte_column, &st.lte_state) {
            let schema_err = lte_st.incompatible.then(|| {
                format!(
                    "incompatible column types for comparison: {} vs {}",
                    st.dtype, lte_st.target_dtype
                )
            });
            let normal = if lte_st.violations > 0 && lte_st.non_finite > 0 {
                (
                    false,
                    format!(
                        "{} rows violate {} <= {other}, {} rows contain non-finite values",
                        lte_st.violations, rule.column, lte_st.non_finite
                    ),
                )
            } else if lte_st.non_finite > 0 {
                (
                    false,
                    format!("{} rows contain non-finite values", lte_st.non_finite),
                )
            } else if lte_st.violations == 0 {
                (true, format!("all comparable rows <= {other}"))
            } else {
                (
                    false,
                    format!(
                        "{} rows violate {} <= {other}",
                        lte_st.violations, rule.column
                    ),
                )
            };
            push_res(
                format!("lte_column {other}"),
                DqDimension::Consistency,
                schema_err,
                normal,
                lte_st.samples.clone(),
            );
        }

        if let (Some(ref other), Some(ref gte_st)) = (&rule.gte_column, &st.gte_state) {
            let schema_err = gte_st.incompatible.then(|| {
                format!(
                    "incompatible column types for comparison: {} vs {}",
                    st.dtype, gte_st.target_dtype
                )
            });
            let normal = if gte_st.violations > 0 && gte_st.non_finite > 0 {
                (
                    false,
                    format!(
                        "{} rows violate {} >= {other}, {} rows contain non-finite values",
                        gte_st.violations, rule.column, gte_st.non_finite
                    ),
                )
            } else if gte_st.non_finite > 0 {
                (
                    false,
                    format!("{} rows contain non-finite values", gte_st.non_finite),
                )
            } else if gte_st.violations == 0 {
                (true, format!("all comparable rows >= {other}"))
            } else {
                (
                    false,
                    format!(
                        "{} rows violate {} >= {other}",
                        gte_st.violations, rule.column
                    ),
                )
            };
            push_res(
                format!("gte_column {other}"),
                DqDimension::Consistency,
                schema_err,
                normal,
                gte_st.samples.clone(),
            );
        }

        if let Some(max_age) = rule.max_age_days {
            let schema_err =
                (!st.is_temporal).then(|| format!("non-temporal column type ({})", st.dtype));
            let (normal, samples) = match st.max_day {
                Some(max_day) => {
                    let age = as_of_day as i64 - max_day as i64;
                    let d_str = format_epoch_days(max_day);
                    if age < 0 {
                        (
                            (
                                false,
                                format!(
                                    "latest {d_str} is {} day(s) after {} (future date exceeds as_of)",
                                    -age,
                                    format_epoch_days(as_of_day)
                                ),
                            ),
                            vec![d_str],
                        )
                    } else {
                        let ok = age <= max_age as i64;
                        (
                            (
                                ok,
                                format!(
                                    "latest {d_str} is {age} day(s) before {} (max {max_age})",
                                    format_epoch_days(as_of_day)
                                ),
                            ),
                            if ok { Vec::new() } else { vec![d_str] },
                        )
                    }
                }
                None => (
                    (false, "no non-null dates available".to_string()),
                    Vec::new(),
                ),
            };
            push_res(
                format!("max_age_days <= {max_age}"),
                DqDimension::Timeliness,
                schema_err,
                normal,
                samples,
            );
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
                DimensionStatus::Pass
            } else {
                DimensionStatus::Fail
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

#[derive(Debug, Clone, Serialize)]
pub struct RulePackSummary {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub rule_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct RulesListReport {
    pub directory: String,
    pub templates: Vec<RulePackSummary>,
}

/// Discover and validate `.json` rule-pack templates inside `dir` in deterministic filename order.
pub fn list_rule_packs(dir: &Path) -> Result<RulesListReport> {
    let meta = std::fs::metadata(dir).map_err(|e| {
        Error::Io(std::io::Error::new(
            e.kind(),
            format!("rules directory '{}': {e}", dir.display()),
        ))
    })?;
    if !meta.is_dir() {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("rules path '{}' is not a directory", dir.display()),
        )));
    }

    let mut json_paths: Vec<std::path::PathBuf> = Vec::new();
    for entry_res in std::fs::read_dir(dir)? {
        let entry = entry_res?;
        let fname = entry.file_name();
        if fname.to_string_lossy().starts_with('.') {
            continue;
        }
        let path = entry.path();
        let is_json = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("json"));
        if !is_json {
            continue;
        }
        let entry_meta = std::fs::metadata(&path).map_err(|e| {
            Error::Io(std::io::Error::new(
                e.kind(),
                format!("rules entry '{}': {e}", path.display()),
            ))
        })?;
        if entry_meta.is_dir() {
            continue;
        }
        json_paths.push(path);
    }
    json_paths.sort_by(|a, b| a.file_name().cmp(&b.file_name()));

    let mut templates = Vec::with_capacity(json_paths.len());
    for p in json_paths {
        let rs = load_rules(&p).map_err(|e| match e {
            Error::RulesParse(se) => Error::InvalidRule(format!(
                "rules '{}' failed to parse JSON: {se}",
                p.display()
            )),
            Error::InvalidRule(msg) if !msg.starts_with("rules '") => {
                Error::InvalidRule(format!("rules '{}': {msg}", p.display()))
            }
            other => other,
        })?;
        templates.push(RulePackSummary {
            path: p.display().to_string(),
            name: non_empty_trimmed(&rs.name),
            version: non_empty_trimmed(&rs.version),
            description: non_empty_trimmed(&rs.description),
            rule_count: rs.rules.len(),
        });
    }

    Ok(RulesListReport {
        directory: dir.display().to_string(),
        templates,
    })
}

/// Infer a draft, annotated `RuleSet` from a baseline dataset in a single bounded-memory
/// streaming pass: completeness (`max_null_pct`), accuracy (`min`/`max` only when no
/// `NaN`/`±Inf` values are present), and validity (`allowed_values` for `<= 20` distinct
/// values, plus `no_whitespace` only when the baseline itself has no padded values).
/// Thresholds are conservative starting points and should be reviewed before enforcing in CI.
pub fn infer_rules(path: &Path) -> Result<RuleSet> {
    use crate::io::open_batches;
    const INFER_MAX_CATEGORIES: usize = 20;

    struct InferColState {
        name: String,
        dtype: DataType,
        nulls: usize,
        has_non_finite: bool,
        min: Option<f64>,
        max: Option<f64>,
        distinct: HashSet<String>,
        distinct_capped: bool,
        has_whitespace: bool,
        format_error: bool,
    }

    let stream = open_batches(path)?;
    let schema = stream.schema.clone();
    let mut states: Vec<InferColState> = schema
        .fields()
        .iter()
        .map(|f| InferColState {
            name: f.name().clone(),
            dtype: f.data_type().clone(),
            nulls: 0,
            has_non_finite: false,
            min: None,
            max: None,
            distinct: HashSet::new(),
            distinct_capped: false,
            has_whitespace: false,
            format_error: false,
        })
        .collect();

    let fmt_opts = FormatOptions::default();
    let mut total_rows = 0usize;
    for batch_res in stream {
        let batch = batch_res?;
        let n = batch.num_rows();
        total_rows += n;
        for (ci, st) in states.iter_mut().enumerate() {
            let col = batch.column(ci);
            st.nulls += col.logical_null_count();
            if is_numeric(&st.dtype) {
                for row in 0..n {
                    match extract_num_sample(col.as_ref(), row) {
                        None => {}
                        Some(NumSample::Finite(v)) => {
                            st.min = Some(st.min.map_or(v, |m| m.min(v)));
                            st.max = Some(st.max.map_or(v, |m| m.max(v)));
                        }
                        Some(NumSample::NaN | NumSample::PosInf | NumSample::NegInf) => {
                            st.has_non_finite = true;
                        }
                    }
                }
            } else if (is_string_or_str_dict(&st.dtype) || st.dtype == DataType::Boolean)
                && !st.format_error
                && !st.distinct_capped
            {
                let col_nulls = col.logical_nulls();
                match ArrayFormatter::try_new(col.as_ref(), &fmt_opts) {
                    Ok(formatter) => {
                        for row in 0..n {
                            if col_nulls.as_ref().is_some_and(|nb| nb.is_null(row)) {
                                continue;
                            }
                            let s = formatter.value(row).to_string();
                            if st.dtype != DataType::Boolean && s.trim() != s {
                                st.has_whitespace = true;
                            }
                            if !st.distinct.contains(&s) {
                                if st.distinct.len() < INFER_MAX_CATEGORIES {
                                    st.distinct.insert(s);
                                } else {
                                    st.distinct_capped = true;
                                    break;
                                }
                            }
                        }
                    }
                    Err(_) => {
                        st.format_error = true;
                    }
                }
            }
        }
    }

    let mut rules = Vec::new();
    for st in states {
        let null_pct = if total_rows > 0 {
            (st.nulls as f64 / total_rows as f64) * 100.0
        } else {
            0.0
        };
        let max_null_pct = if st.nulls == 0 {
            0.0
        } else {
            (null_pct + 1.0).ceil().min(100.0)
        };
        let null_sev = if st.nulls == 0 {
            Severity::High
        } else {
            Severity::Medium
        };
        rules.push(ColumnRule {
            column: st.name.clone(),
            max_null_pct: Some(max_null_pct),
            dimension: Some(DqDimension::Completeness),
            severity: Some(null_sev),
            rationale: Some(
                "Draft null-rate threshold inferred from baseline; review and calibrate."
                    .to_string(),
            ),
            ..Default::default()
        });

        if is_numeric(&st.dtype) {
            if !st.has_non_finite && (st.min.is_some() || st.max.is_some()) {
                rules.push(ColumnRule {
                    column: st.name.clone(),
                    min: st.min,
                    max: st.max,
                    dimension: Some(DqDimension::Accuracy),
                    severity: Some(Severity::High),
                    rationale: Some(
                        "Draft numeric bounds inferred from baseline; review and calibrate."
                            .to_string(),
                    ),
                    ..Default::default()
                });
            }
        } else if !st.format_error
            && !st.distinct_capped
            && !st.distinct.is_empty()
            && st.distinct.len() <= INFER_MAX_CATEGORIES
        {
            let mut vals: Vec<String> = st.distinct.into_iter().collect();
            vals.sort();
            let no_ws = (st.dtype != DataType::Boolean && !st.has_whitespace).then_some(true);
            rules.push(ColumnRule {
                column: st.name.clone(),
                allowed_values: Some(vals),
                no_whitespace: no_ws,
                dimension: Some(DqDimension::Validity),
                severity: Some(Severity::High),
                rationale: Some(
                    "Draft allowed-values domain inferred from baseline; review and calibrate."
                        .to_string(),
                ),
                ..Default::default()
            });
        }
    }

    if rules.is_empty() {
        return Err(Error::InvalidRule(
            "no rules could be inferred from dataset".to_string(),
        ));
    }

    let ruleset = RuleSet {
        name: Some("Draft DQ Ruleset".to_string()),
        version: Some("0.1.0".to_string()),
        description: Some(
            "Draft rules inferred from baseline dataset. Review and calibrate thresholds before enforcing in CI."
                .to_string(),
        ),
        rules,
    };
    validate_rules(&ruleset)?;
    Ok(ruleset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{DictionaryArray, Int32Array, RecordBatch, StringArray};
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::fs::File;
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
                    unique: Some(true),
                    ..Default::default()
                },
                ColumnRule {
                    column: "ccy".to_string(),
                    allowed_values: Some(vec!["USD".to_string(), "EUR".to_string()]),
                    ..Default::default()
                },
                ColumnRule {
                    column: "lgd".to_string(),
                    max_null_pct: Some(50.0),
                    min: Some(0.0),
                    max: Some(1.0),
                    ..Default::default()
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
                    min: Some(0.0),
                    max: Some(1.0),
                    ..Default::default()
                },
                ColumnRule {
                    column: "dirty".to_string(),
                    min: Some(0.0),
                    ..Default::default()
                },
                ColumnRule {
                    column: "cat".to_string(),
                    allowed_values: Some(vec!["USD".to_string(), "EUR".to_string()]),
                    ..Default::default()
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

    #[test]
    fn evaluates_whitespace_pattern_cross_col_and_freshness_rules() {
        use crate::arrow_ext::parse_iso_date;
        use arrow::array::Date32Array;

        let path = std::env::temp_dir().join("dataslice_test_check_v03.parquet");
        let d_start = parse_iso_date("2025-01-01").unwrap();
        let d_mid = parse_iso_date("2025-01-10").unwrap();
        let d_bad = parse_iso_date("2024-12-31").unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("ccy", DataType::Utf8, true),
            Field::new("trade_id", DataType::Utf8, false),
            Field::new("lo", DataType::Float64, true),
            Field::new("hi", DataType::Float64, true),
            Field::new("start_date", DataType::Date32, true),
            Field::new("end_date", DataType::Date32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("USD"), Some("EUR "), None])),
                Arc::new(StringArray::from(vec!["TRD_001", "TRD_002", "BAD_ID"])),
                Arc::new(Float64Array::from(vec![Some(1.0), Some(5.0), None])),
                Arc::new(Float64Array::from(vec![Some(2.0), Some(3.0), Some(4.0)])),
                Arc::new(Date32Array::from(vec![
                    Some(d_start),
                    Some(d_mid),
                    Some(d_start),
                ])),
                Arc::new(Date32Array::from(vec![
                    Some(d_mid),
                    Some(d_bad),
                    Some(d_mid),
                ])),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {"column": "ccy", "no_whitespace": true},
                    {"column": "trade_id", "pattern": "^TRD_[0-9]{3}$"},
                    {"column": "lo", "lte_column": "hi"},
                    {"column": "hi", "gte_column": "lo"},
                    {"column": "start_date", "lte_column": "end_date"},
                    {"column": "start_date", "max_age_days": 5},
                    {"column": "start_date", "max_age_days": 10},
                    {"column": "lo", "lte_column": "ccy"},
                    {"column": "ccy", "max_age_days": 5}
                ]
            }"#,
        )
        .unwrap();
        let opts = CheckOptions {
            as_of: parse_iso_date("2025-01-18"),
        };
        let report = check_file_with_options(&path, &rules, &opts).unwrap();
        assert_eq!(report.results.len(), 9);
        assert!(!report.results[0].passed); // no_whitespace fails on "EUR "
        assert_eq!(report.results[0].dimension, DqDimension::Validity);
        assert!(!report.results[1].passed); // pattern fails on "BAD_ID"
        assert_eq!(report.results[1].dimension, DqDimension::Validity);
        assert!(!report.results[2].passed); // lo <= hi fails (5.0 > 3.0)
        assert_eq!(report.results[2].dimension, DqDimension::Consistency);
        assert!(!report.results[3].passed); // hi >= lo fails (3.0 < 5.0)
        assert!(!report.results[4].passed); // start_date <= end_date fails
        assert!(!report.results[5].passed); // max_age_days <= 5 fails (8 days old)
        assert_eq!(report.results[5].dimension, DqDimension::Timeliness);
        assert!(report.results[6].passed); // max_age_days <= 10 passes (8 days old)
        assert!(!report.results[7].passed); // incompatible types lo vs ccy
        assert!(!report.results[8].passed); // non-temporal ccy

        // Invalid regex / blank / self-compare / disabled-only rejected during validation
        for bad_json in [
            r#"{"rules":[{"column":"ccy","pattern":"[unclosed"}]}"#,
            r#"{"rules":[{"column":"ccy","pattern":""}]}"#,
            r#"{"rules":[{"column":"lo","lte_column":"  "}]}"#,
            r#"{"rules":[{"column":"lo","gte_column":""}]}"#,
            r#"{"rules":[{"column":"lo","lte_column":"lo"}]}"#,
            r#"{"rules":[{"column":"lo","gte_column":"lo"}]}"#,
            r#"{"rules":[{"column":"ccy","no_whitespace":false}]}"#,
        ] {
            let bad = serde_json::from_str::<RuleSet>(bad_json).unwrap();
            assert!(validate_rules(&bad).is_err(), "expected err for {bad_json}");
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn cross_col_exact_int64_mixed_float_nonfinite_and_freshness_edges() {
        use crate::arrow_ext::parse_iso_date;
        use arrow::array::{Date32Array, Int64Array, TimestampSecondArray};
        use arrow_schema::TimeUnit;

        let path = std::env::temp_dir().join("dataslice_test_check_exact_edges.parquet");
        let d_today = parse_iso_date("2025-01-10").unwrap();
        let d_future = parse_iso_date("2025-01-15").unwrap();
        let ts_noon = (d_today as i64) * 86_400 + 43_200;
        let schema = Arc::new(Schema::new(vec![
            Field::new("clean_s", DataType::Utf8, false),
            Field::new("i_big", DataType::Int64, false),
            Field::new("i_small", DataType::Int64, false),
            Field::new("f_pow63", DataType::Float64, false),
            Field::new("f_a", DataType::Float64, false),
            Field::new("f_b", DataType::Float64, false),
            Field::new("d_col", DataType::Date32, false),
            Field::new("d_future", DataType::Date32, false),
            Field::new("d_null", DataType::Date32, true),
            Field::new("ts_col", DataType::Timestamp(TimeUnit::Second, None), false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["ID_01", "ID_02"])),
                Arc::new(Int64Array::from(vec![9_007_199_254_740_993_i64, i64::MAX])),
                Arc::new(Int64Array::from(vec![9_007_199_254_740_992_i64, i64::MAX])),
                Arc::new(Float64Array::from(vec![
                    9_223_372_036_854_775_808.0, // 2^63 (exact in f64)
                    9_223_372_036_854_775_808.0,
                ])),
                Arc::new(Float64Array::from(vec![5.0, f64::NAN])),
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
                Arc::new(Date32Array::from(vec![d_today, d_today])),
                Arc::new(Date32Array::from(vec![d_future, d_future])),
                Arc::new(Date32Array::from(vec![None, None])),
                Arc::new(TimestampSecondArray::from(vec![ts_noon, ts_noon])),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {"column": "clean_s", "no_whitespace": true, "pattern": "^ID_[0-9]{2}$"},
                    {"column": "i_small", "lte_column": "i_big"},
                    {"column": "i_big", "lte_column": "i_small"},
                    {"column": "f_pow63", "lte_column": "i_big"},
                    {"column": "f_a", "lte_column": "f_b"},
                    {"column": "d_col", "lte_column": "ts_col"},
                    {"column": "ts_col", "lte_column": "d_col"},
                    {"column": "d_col", "max_age_days": 0},
                    {"column": "d_future", "max_age_days": 30},
                    {"column": "d_null", "max_age_days": 30}
                ]
            }"#,
        )
        .unwrap();
        let report = check_file_with_options(
            &path,
            &rules,
            &CheckOptions {
                as_of: Some(d_today),
            },
        )
        .unwrap();
        assert!(report.results[0].passed); // no_whitespace passes
        assert!(report.results[1].passed); // pattern passes
        assert!(report.results[2].passed); // i_small <= i_big passes
        assert!(!report.results[3].passed); // 2^53+1 <= 2^53 MUST fail (exact i128!)
        assert!(!report.results[4].passed); // 2^63 <= i64::MAX MUST fail
        assert!(!report.results[5].passed); // both violation and NaN reported
        assert!(report.results[5].detail.contains("violate"));
        assert!(report.results[5].detail.contains("non-finite"));
        assert!(report.results[6].passed); // d_col (00:00) <= ts_col (12:00)
        assert!(!report.results[7].passed); // ts_col (12:00) <= d_col (00:00) fails
        assert!(report.results[8].passed); // exact boundary age == 0 passes
        assert!(!report.results[9].passed); // future date fails
        assert!(report.results[9].detail.contains("after"));
        assert!(!report.results[10].passed); // all-null temporal fails
        assert!(report.results[10].detail.contains("no non-null dates"));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn infer_rules_roundtrips_through_validate_and_check() {
        let path = std::env::temp_dir().join("dataslice_test_infer_rules.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("ccy8", DataType::Utf8, false),
            Field::new("hi_card", DataType::Utf8, false),
            Field::new("dirty_ws", DataType::Utf8, false),
            Field::new("amt", DataType::Float64, true),
            Field::new("dirty_num", DataType::Float64, true),
            Field::new("all_null", DataType::Float64, true),
        ]));
        let ccy8: Vec<&str> = (0..21)
            .map(|i| ["USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "NZD"][i % 8])
            .collect();
        let hi_owned: Vec<String> = (0..21).map(|i| format!("V{i:02}")).collect();
        let hi_refs: Vec<&str> = hi_owned.iter().map(String::as_str).collect();
        let dirty_ws: Vec<&str> = (0..21)
            .map(|i| if i == 0 { "USD " } else { "USD" })
            .collect();
        let amt: Vec<Option<f64>> = (0..21)
            .map(|i| if i == 0 { None } else { Some(i as f64) })
            .collect();
        let dirty_num: Vec<Option<f64>> = (0..21)
            .map(|i| {
                if i == 0 {
                    Some(f64::NAN)
                } else {
                    Some(i as f64)
                }
            })
            .collect();
        let all_null: Vec<Option<f64>> = vec![None; 21];

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(ccy8)),
                Arc::new(StringArray::from(hi_refs)),
                Arc::new(StringArray::from(dirty_ws)),
                Arc::new(Float64Array::from(amt)),
                Arc::new(Float64Array::from(dirty_num)),
                Arc::new(Float64Array::from(all_null)),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules = infer_rules(&path).unwrap();
        validate_rules(&rules).unwrap();

        // Serialized ruleset omits unset optional fields (no `: null` noise)
        let json = serde_json::to_string_pretty(&rules).unwrap();
        assert!(
            !json.contains(": null"),
            "unexpected null field in:\n{json}"
        );

        // 8-value categorical infers allowed_values + no_whitespace; 21-value omits allowed_values
        let ccy_rule = rules
            .rules
            .iter()
            .find(|r| r.column == "ccy8" && r.allowed_values.is_some())
            .expect("ccy8 should infer allowed_values");
        assert_eq!(ccy_rule.allowed_values.as_ref().unwrap().len(), 8);
        assert_eq!(ccy_rule.no_whitespace, Some(true));
        assert!(rules
            .rules
            .iter()
            .all(|r| !(r.column == "hi_card" && r.allowed_values.is_some())));

        // Dirty whitespace omits no_whitespace; dirty NaN omits min/max bounds
        let dirty_ws_rule = rules
            .rules
            .iter()
            .find(|r| r.column == "dirty_ws" && r.allowed_values.is_some())
            .expect("dirty_ws should infer allowed_values");
        assert!(dirty_ws_rule.no_whitespace.is_none());
        assert!(rules
            .rules
            .iter()
            .all(|r| !(r.column == "dirty_num" && (r.min.is_some() || r.max.is_some()))));
        assert!(rules
            .rules
            .iter()
            .all(|r| !(r.column == "all_null" && (r.min.is_some() || r.max.is_some()))));

        let report = check_file(&path, &rules).unwrap();
        assert!(
            report.all_passed,
            "inferred rules must pass baseline: {report:?}"
        );
        assert!(report
            .dimensions
            .iter()
            .all(|d| d.status == DimensionStatus::Pass));

        let serialized = serde_json::to_value(&report.dimensions[0]).unwrap();
        assert_eq!(serialized["status"], "PASS");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn conditional_when_rules_and_list_rule_packs() {
        use arrow::array::{BooleanArray, Date32Array, Int64Array, UInt64Array};
        use arrow::datatypes::Int32Type;
        use std::io::Write;

        let path = std::env::temp_dir().join("dataslice_test_when_rules.parquet");
        let d1 = parse_iso_date("2025-01-10").unwrap();
        let d2 = parse_iso_date("2025-02-15").unwrap();
        // Dictionary(Int32, Utf8) where key=2 points to a NULL entry in dictionary values!
        let dict_vals = StringArray::from(vec![Some("IR"), Some("CREDIT"), None]);
        let dict_keys = Int32Array::from(vec![Some(0), Some(1), Some(2), None]);
        let dict_arr = DictionaryArray::<Int32Type>::try_new(dict_keys, Arc::new(dict_vals))
            .expect("valid dictionary");
        // Non-string dictionary (Dictionary(Int32, Int64))
        let int_dict_vals = Int64Array::from(vec![100, 200]);
        let int_dict_keys = Int32Array::from(vec![0, 1, 0, 1]);
        let int_dict_arr =
            DictionaryArray::<Int32Type>::try_new(int_dict_keys, Arc::new(int_dict_vals))
                .expect("valid int dictionary");

        let schema = Arc::new(Schema::new(vec![
            Field::new("segment", DataType::Utf8, true),
            Field::new(
                "desk_dict",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "code_dict",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64)),
                false,
            ),
            Field::new("is_defaulted", DataType::Boolean, true),
            Field::new("seq_id", DataType::Int64, false),
            Field::new("big_u64", DataType::UInt64, false),
            Field::new("as_of_date", DataType::Date32, false),
            Field::new("lgd", DataType::Float64, true),
            Field::new("maturity", DataType::Float64, false),
            Field::new("wild_num", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("RETAIL"),
                    Some("CORP"),
                    Some("RETAIL"),
                    None,
                ])),
                Arc::new(dict_arr),
                Arc::new(int_dict_arr),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(false),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![
                    9_007_199_254_740_993_i64,
                    9_007_199_254_740_992_i64,
                    10,
                    20,
                ])),
                Arc::new(UInt64Array::from(vec![
                    (i64::MAX as u64) + 50,
                    (i64::MAX as u64) + 5,
                    1,
                    2,
                ])),
                Arc::new(Date32Array::from(vec![d1, d2, d1, d2])),
                Arc::new(Float64Array::from(vec![Some(0.4), None, None, Some(1.5)])),
                Arc::new(Float64Array::from(vec![25.0, 50.0, 30.0, 40.0])),
                Arc::new(Float64Array::from(vec![
                    10.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::NAN,
                ])),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {
                        "column": "lgd",
                        "max_null_pct": 0.0,
                        "when": {"column": "is_defaulted", "eq": true}
                    },
                    {
                        "column": "maturity",
                        "max": 35.0,
                        "when": {"column": "segment", "eq": "RETAIL"}
                    },
                    {
                        "column": "lgd",
                        "max": 1.0,
                        "when": {"column": "segment", "is_null": false}
                    },
                    {
                        "column": "maturity",
                        "max": 30.0,
                        "when": {"column": "seq_id", "eq": 9007199254740993}
                    },
                    {
                        "column": "maturity",
                        "max": 35.0,
                        "when": {"column": "as_of_date", "eq": "2025-01-10"}
                    },
                    {
                        "column": "maturity",
                        "max": 35.0,
                        "when": {"column": "segment", "eq": "RETIAL"}
                    },
                    {
                        "column": "maturity",
                        "max": 35.0,
                        "when": {"column": "segment", "eq": "SOV"},
                        "allow_empty_match": true
                    },
                    {
                        "column": "maturity",
                        "max": 100.0,
                        "when": {"column": "maturity", "eq": "NOT_A_NUMBER"},
                        "allow_empty_match": true
                    },
                    {
                        "column": "maturity",
                        "min": 0.0
                    },
                    {
                        "column": "maturity",
                        "max": 50.0,
                        "when": {"column": "desk_dict", "in_values": ["IR", "CREDIT"]}
                    },
                    {
                        "column": "desk_dict",
                        "max_null_pct": 0.0,
                        "when": {"column": "desk_dict", "ne": "CREDIT"}
                    },
                    {
                        "column": "maturity",
                        "max": 100.0,
                        "when": {"column": "code_dict", "eq": "100"},
                        "allow_empty_match": true
                    },
                    {
                        "column": "wild_num",
                        "max": 100.0,
                        "when": {"column": "wild_num", "gt": 0.0}
                    },
                    {
                        "column": "wild_num",
                        "min": -100.0,
                        "when": {"column": "wild_num", "lt": 0.0}
                    },
                    {
                        "column": "maturity",
                        "max": 25.0,
                        "when": {"column": "big_u64", "gt": 9223372036854775817}
                    },
                    {
                        "column": "maturity",
                        "min": 40.0,
                        "when": {
                            "column": "as_of_date",
                            "gt": "2025-01-10",
                            "lte": "2025-02-15",
                            "in_values": ["2025-02-15"]
                        }
                    },
                    {
                        "column": "segment",
                        "min": 0.0,
                        "when": {"column": "segment", "eq": "SOV"},
                        "allow_empty_match": true
                    },
                    {
                        "column": "maturity",
                        "max": 45.0,
                        "when": {"column": "segment", "is_null": true}
                    }
                ]
            }"#,
        )
        .unwrap();
        let rep = check_file(&path, &rules).unwrap();
        assert_eq!(rep.results.len(), 18);
        assert!(rep.results[0].passed); // 1 defaulted row, lgd=0.4 non-null
        assert_eq!(rep.results[0].evaluated_rows, Some(1));
        assert!(rep.results[1].passed); // 2 RETAIL rows (25, 30 <= 35), ignores CORP 50
        assert_eq!(rep.results[1].evaluated_rows, Some(2));
        assert!(rep.results[2].passed); // ignores row 3 (segment=null, lgd=1.5)
        assert_eq!(rep.results[2].evaluated_rows, Some(3));
        assert!(rep.results[3].passed); // exact Int64 2^53+1 matches only row 0 (25 <= 30)
        assert_eq!(rep.results[3].evaluated_rows, Some(1));
        assert!(rep.results[4].passed); // 2 rows on 2025-01-10 (25, 30 <= 35)
        assert_eq!(rep.results[4].evaluated_rows, Some(2));
        assert!(!rep.results[5].passed); // 0 matched rows ("RETIAL" typo) fails by default
        assert_eq!(rep.results[5].evaluated_rows, Some(0));
        assert!(rep.results[6].passed); // 0 matched rows allowed by allow_empty_match: true
        assert!(!rep.results[7].passed); // incompatible predicate MUST fail closed + evaluated_rows: None!
        assert!(rep.results[7].evaluated_rows.is_none());
        assert!(rep.results[7]
            .detail
            .starts_with("incompatible 'when' predicate: "));
        assert!(rep.results[8].passed);
        assert!(rep.results[8].evaluated_rows.is_none());
        // Dictionary(Int32, Utf8): key=2 points to NULL value, so only rows 0 ("IR") and 1 ("CREDIT") match!
        assert!(rep.results[9].passed);
        assert_eq!(rep.results[9].evaluated_rows, Some(2));
        assert!(rep.results[10].passed); // ne: "CREDIT" skips BOTH key=3 (key null) AND key=2 (dict value null), matching only row 0 ("IR")!
        assert_eq!(rep.results[10].evaluated_rows, Some(1));
        assert!(!rep.results[11].passed); // Dictionary(Int32, Int64) is NOT a string dict -> fails closed!
        assert!(rep.results[11].evaluated_rows.is_none());
        // +Inf matches gt: 0.0 (rows 0 and 1 -> 2 rows; NaN at row 3 is skipped), then max <= 100 fails on +Inf!
        assert!(!rep.results[12].passed);
        assert_eq!(rep.results[12].evaluated_rows, Some(2));
        assert!(rep.results[12].detail.contains("1 +Inf"));
        // -Inf matches lt: 0.0 (row 2 -> 1 row; NaN skipped), then min >= -100 fails on -Inf!
        assert!(!rep.results[13].passed);
        assert_eq!(rep.results[13].evaluated_rows, Some(1));
        assert!(rep.results[13].detail.contains("1 -Inf"));
        // u64 > i64::MAX exact comparison: (i64::MAX + 50) > (i64::MAX + 10) matches only row 0 (maturity=25)
        assert!(rep.results[14].passed);
        assert_eq!(rep.results[14].evaluated_rows, Some(1));
        // temporal gt + lte + in_values matches rows 1 & 3 (2025-02-15, maturity 50 & 40 >= 40)
        assert!(rep.results[15].passed);
        assert_eq!(rep.results[15].evaluated_rows, Some(2));
        // target-column schema mismatch (`segment` is Utf8, `min: 0.0`) MUST fail closed even on 0 matched rows + allow_empty_match: true!
        assert!(!rep.results[16].passed);
        assert!(rep.results[16].detail.contains("non-numeric column type"));
        // is_null: true matches row 3 (maturity 40 <= 45)
        assert!(rep.results[17].passed);
        assert_eq!(rep.results[17].evaluated_rows, Some(1));

        // Unconditional & when_error rules omit evaluated_rows in JSON; valid conditional rules include it
        let json_val = serde_json::to_value(&rep).unwrap();
        assert_eq!(json_val["results"][1]["evaluated_rows"], 2);
        assert!(json_val["results"][7].get("evaluated_rows").is_none());
        assert!(json_val["results"][8].get("evaluated_rows").is_none());

        // CSV all-empty column (`DataType::Null` / `NullArray`): logical_nulls & logical_null_count
        let csv_path = std::env::temp_dir().join("dataslice_test_null_array.csv");
        {
            let mut cf = File::create(&csv_path).unwrap();
            writeln!(cf, "id,empty_col,val").unwrap();
            writeln!(cf, "1,,10").unwrap();
            writeln!(cf, "2,,20").unwrap();
        }
        let csv_rules: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {"column": "empty_col", "max_null_pct": 0.0},
                    {"column": "val", "max": 25.0, "when": {"column": "empty_col", "is_null": true}},
                    {"column": "val", "max": 5.0, "when": {"column": "empty_col", "is_null": false}, "allow_empty_match": true}
                ]
            }"#,
        )
        .unwrap();
        let csv_rep = check_file(&csv_path, &csv_rules).unwrap();
        assert!(!csv_rep.results[0].passed); // 100% null MUST fail max_null_pct <= 0.0!
        assert!(csv_rep.results[0].detail.contains("100.00% (2 nulls)"));
        assert!(csv_rep.results[1].passed); // is_null: true matches both rows!
        assert_eq!(csv_rep.results[1].evaluated_rows, Some(2));
        assert!(csv_rep.results[2].passed); // is_null: false matches 0 rows!
        assert_eq!(csv_rep.results[2].evaluated_rows, Some(0));
        // infer_rules on CSV with DataType::Null column must round-trip cleanly too
        let csv_inferred = infer_rules(&csv_path).unwrap();
        assert!(check_file(&csv_path, &csv_inferred).unwrap().all_passed);
        let _ = std::fs::remove_file(&csv_path);

        // Validation rejections for bad / contradictory predicates
        for bad_pred in [
            r#"{"rules":[{"column":"lgd","min":0.0,"allow_empty_match":true}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":""}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"segment"}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"segment","is_null":true,"eq":"CORP"}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"segment","in_values":[]}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"is_defaulted","gt":true}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"is_defaulted","eq":true,"in_values":["true"]}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"segment","eq":"A","ne":"A"}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","eq":5,"ne":5.0}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","eq":-0.0,"ne":0.0}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","gt":10,"lt":5}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","gt":10,"lte":10.0}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","eq":5,"gt":5}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","eq":5,"in_values":["5"]}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"x","gt":10,"lt":"2025-01-01"}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"d","gt":"not-a-date"}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"d","gt":"2025-02-01","lt":"2025-01-01"}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"d","gt":"2025-02-01","in_values":["2025-01-15"]}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"segment","eq":"SOV","in_values":["CORP","RETAIL"]}}]}"#,
            r#"{"rules":[{"column":"lgd","min":0.0,"when":{"column":"segment","ne":"SOV","in_values":["SOV"]}}]}"#,
        ] {
            let parsed = serde_json::from_str::<RuleSet>(bad_pred).unwrap();
            assert!(
                validate_rules(&parsed).is_err(),
                "expected err for {bad_pred}"
            );
        }

        // list_rule_packs discovers and validates all bundled templates in repo rules/
        let repo_rules = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("rules");
        let listed = list_rule_packs(&repo_rules).unwrap();
        assert!(listed.templates.len() >= 2);
        assert!(listed
            .templates
            .iter()
            .any(|t| t.path.ends_with("credit_irb_template.json")));
        assert!(listed
            .templates
            .iter()
            .any(|t| t.path.ends_with("market_risk_ima_template.json")));

        // list_rule_packs edge cases: empty dir, dotfile ignored, subdirectory named *.json ignored,
        // non-ruleset JSON errors with filename context, and Unix FIFO rejected without blocking.
        let tmp_rules_dir = std::env::temp_dir().join("dataslice_test_rules_list_dir");
        let _ = std::fs::remove_dir_all(&tmp_rules_dir);
        std::fs::create_dir_all(tmp_rules_dir.join("nested.json")).unwrap();
        File::create(tmp_rules_dir.join(".hidden_bad.json"))
            .unwrap()
            .write_all(b"not valid json")
            .unwrap();
        let empty_listed = list_rule_packs(&tmp_rules_dir).unwrap();
        assert!(empty_listed.templates.is_empty());

        let bad_json_path = tmp_rules_dir.join("not_a_ruleset.json");
        File::create(&bad_json_path)
            .unwrap()
            .write_all(br#"{"hello": "world"}"#)
            .unwrap();
        let bad_err = list_rule_packs(&tmp_rules_dir).unwrap_err().to_string();
        assert!(
            bad_err.contains("not_a_ruleset.json"),
            "expected filename in error, got: {bad_err}"
        );
        let _ = std::fs::remove_file(&bad_json_path);

        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;
            let fifo_path = tmp_rules_dir.join("fifo_pack.json");
            let c_path = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo should succeed");
            let fifo_err = list_rule_packs(&tmp_rules_dir).unwrap_err().to_string();
            assert!(
                fifo_err.contains("fifo_pack.json") && fifo_err.contains("not a regular file"),
                "expected non-regular-file error with filename, got: {fifo_err}"
            );
            let load_fifo_err = load_rules(&fifo_path).unwrap_err().to_string();
            assert!(load_fifo_err.contains("not a regular file"));
        }

        let _ = std::fs::remove_dir_all(&tmp_rules_dir);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn failure_samples_bounded_to_five_and_omitted_when_passing() {
        use arrow::array::Date32Array;

        let path = std::env::temp_dir().join("dataslice_test_fail_samples.parquet");
        let old_d = parse_iso_date("2024-01-01").unwrap();
        let as_of_d = parse_iso_date("2025-01-01").unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("num", DataType::Float64, false),
            Field::new("hi", DataType::Float64, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("dt", DataType::Date32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    -10.0,
                    -9.0,
                    -8.0,
                    -7.0,
                    -6.0,
                    -5.0,
                    f64::NAN,
                    100.0,
                ])),
                Arc::new(Float64Array::from(vec![
                    0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 50.0,
                ])),
                Arc::new(StringArray::from(vec![
                    "A", "A", "B", "B", "C", "C", "D", "D",
                ])),
                Arc::new(Date32Array::from(vec![old_d; 8])),
            ],
        )
        .unwrap();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let rules: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {"column": "num", "min": 0.0, "max": 50.0},
                    {"column": "num", "lte_column": "hi"},
                    {"column": "id", "unique": true},
                    {"column": "dt", "max_age_days": 30},
                    {"column": "hi", "min": 0.0}
                ]
            }"#,
        )
        .unwrap();
        let rep = check_file_with_options(
            &path,
            &rules,
            &CheckOptions {
                as_of: Some(as_of_d),
            },
        )
        .unwrap();
        // min fails, capped at 5
        assert!(!rep.results[0].passed);
        assert_eq!(rep.results[0].samples.len(), 5);
        assert_eq!(rep.results[0].samples[0], "-10");
        // max fails with NaN and 100
        assert!(!rep.results[1].passed);
        assert!(rep.results[1].samples.contains(&"NaN".to_string()));
        assert!(rep.results[1].samples.contains(&"100".to_string()));
        // lte_column fails with offending pair
        assert!(!rep.results[2].passed);
        assert!(rep.results[2].samples.contains(&"(100, 50)".to_string()));
        // unique fails with duplicate keys
        assert!(!rep.results[3].passed);
        assert_eq!(rep.results[3].samples, vec!["A", "B", "C", "D"]);
        // max_age_days fails with offending latest date
        assert!(!rep.results[4].passed);
        assert_eq!(rep.results[4].samples, vec!["2024-01-01"]);
        // passing rule omits `samples` in JSON
        assert!(rep.results[5].passed);
        let j = serde_json::to_value(&rep.results[5]).unwrap();
        assert!(j.get("samples").is_none());

        let _ = std::fs::remove_file(&path);

        // Temporal cross-col sub-second & pre-1970 negative timestamps preserve exact precision.
        assert_eq!(
            fmt_epoch_ns(1_735_732_800_500_000_000),
            "2025-01-01T12:00:00.5Z"
        );
        assert_eq!(fmt_epoch_ns(-900_000_000), "1969-12-31T23:59:59.1Z");
        assert_eq!(fmt_epoch_ns(-1_000_000_000), "1969-12-31T23:59:59Z");
        assert!(fmt_epoch_ns(i128::MAX).ends_with("ns"));

        // `when`-filtered `min` rule excludes unmatched failing rows from `samples`.
        let wf_path = std::env::temp_dir().join("dataslice_test_when_samples.parquet");
        let wf_schema = Arc::new(Schema::new(vec![
            Field::new("seg", DataType::Utf8, false),
            Field::new("val", DataType::Float64, false),
            Field::new("tag", DataType::Utf8, false),
        ]));
        let wf_batch = RecordBatch::try_new(
            wf_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["CORP", "RETAIL", "RETAIL"])),
                Arc::new(Float64Array::from(vec![-99.0, -5.0, 10.0])),
                Arc::new(StringArray::from(vec!["ok", "bad ", "ok"])),
            ],
        )
        .unwrap();
        let wf_file = File::create(&wf_path).unwrap();
        let mut wf_w = ArrowWriter::try_new(wf_file, wf_schema, None).unwrap();
        wf_w.write(&wf_batch).unwrap();
        wf_w.close().unwrap();
        let wf_rules: RuleSet = serde_json::from_str(
            r#"{
                "rules": [
                    {"column": "val", "min": 0.0, "when": {"column": "seg", "eq": "RETAIL"}},
                    {"column": "val", "min": 0.0, "when": {"column": "seg", "eq": "NONE"}, "allow_empty_match": true},
                    {"column": "tag", "no_whitespace": true}
                ]
            }"#,
        )
        .unwrap();
        let wf_rep = check_file(&wf_path, &wf_rules).unwrap();
        assert_eq!(wf_rep.results[0].samples, vec!["-5"]);
        assert!(wf_rep.results[1].samples.is_empty());
        assert_eq!(wf_rep.results[2].samples, vec!["bad "]);
        let _ = std::fs::remove_file(&wf_path);
    }
}
