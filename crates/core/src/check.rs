use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::arrow_ext::{
    extract_day, extract_epoch_nanos, format_epoch_days, is_numeric, is_temporal, SECS_PER_DAY,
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
}

enum ExactNum {
    Int(i128),
    Float(f64),
    NonFinite,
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
            if v.is_finite() {
                ExactNum::Float(v)
            } else {
                ExactNum::NonFinite
            }
        }
        DataType::Float64 => {
            let v = array.as_any().downcast_ref::<Float64Array>()?.value(row);
            if v.is_finite() {
                ExactNum::Float(v)
            } else {
                ExactNum::NonFinite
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
    for row in 0..n {
        if left.is_null(row) || right.is_null(row) {
            continue;
        }
        if left_is_num {
            match (extract_exact_num(left, row), extract_exact_num(right, row)) {
                (Some(ExactNum::Int(a)), Some(ExactNum::Int(b))) => {
                    if !cmp(a.cmp(&b)) {
                        st.violations += 1;
                    }
                }
                (Some(ExactNum::Float(a)), Some(ExactNum::Float(b))) => match a.partial_cmp(&b) {
                    Some(ord) if cmp(ord) => {}
                    _ => st.violations += 1,
                },
                (Some(ExactNum::Int(i)), Some(ExactNum::Float(f))) => {
                    if !cmp(cmp_int_float(i, f)) {
                        st.violations += 1;
                    }
                }
                (Some(ExactNum::Float(f)), Some(ExactNum::Int(i))) => {
                    if !cmp(cmp_int_float(i, f).reverse()) {
                        st.violations += 1;
                    }
                }
                (Some(_), Some(_)) => st.non_finite += 1,
                _ => {}
            }
        } else if let (Some(a), Some(b)) = (
            extract_epoch_nanos(left, row),
            extract_epoch_nanos(right, row),
        ) {
            if !cmp(a.cmp(&b)) {
                st.violations += 1;
            }
        }
    }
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
    max_day: Option<i32>,
    bad_values: HashSet<String>,
    bad_value_count: usize,
    ws_values: HashSet<String>,
    ws_count: usize,
    pat_values: HashSet<String>,
    pat_count: usize,
    seen: HashSet<String>,
    dup_count: usize,
    format_error: Option<String>,
    lte_state: Option<ColCmpState>,
    gte_state: Option<ColCmpState>,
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
    }
    let stream = open_batches_projected(path, &col_names)?;
    let schema = stream.schema.clone();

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
                })
            }
            None => None,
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
            max_day: None,
            bad_values: HashSet::new(),
            bad_value_count: 0,
            ws_values: HashSet::new(),
            ws_count: 0,
            pat_values: HashSet::new(),
            pat_count: 0,
            seen: HashSet::new(),
            dup_count: 0,
            format_error: None,
            lte_state,
            gte_state,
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

            if rule.max_age_days.is_some() && st.is_temporal {
                for row in 0..n {
                    if let Some(d) = extract_day(col.as_ref(), row) {
                        st.max_day = Some(st.max_day.map_or(d, |m| m.max(d)));
                    }
                }
            }

            if let Some(ref mut lte_st) = st.lte_state {
                if !lte_st.incompatible {
                    let right = batch.column(lte_st.target_idx);
                    eval_cross_col(col.as_ref(), right.as_ref(), n, |o| o.is_le(), lte_st);
                }
            }

            if let Some(ref mut gte_st) = st.gte_state {
                if !gte_st.incompatible {
                    let right = batch.column(gte_st.target_idx);
                    eval_cross_col(col.as_ref(), right.as_ref(), n, |o| o.is_ge(), gte_st);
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

    let as_of_day = options.as_of.unwrap_or_else(today_utc_epoch_day);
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

        if rule.no_whitespace == Some(true) {
            let (passed, detail) = if let Some(ref err) = st.format_error {
                (false, format!("unsupported column type for check: {err}"))
            } else if st.ws_count == 0 {
                (true, "no leading/trailing whitespace".to_string())
            } else {
                let mut sample: Vec<String> = st.ws_values.into_iter().collect();
                sample.sort();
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
            results.push(RuleResult {
                column: rule.column.clone(),
                check: "no_whitespace".to_string(),
                dimension: rule.dimension.unwrap_or(DqDimension::Validity),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if let Some(ref pat) = rule.pattern {
            let (passed, detail) = if let Some(ref err) = st.format_error {
                (false, format!("unsupported column type for check: {err}"))
            } else if st.pat_count == 0 {
                (true, "all non-null values match pattern".to_string())
            } else {
                let mut sample: Vec<String> = st.pat_values.into_iter().collect();
                sample.sort();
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
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("pattern /{pat}/"),
                dimension: rule.dimension.unwrap_or(DqDimension::Validity),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if let (Some(ref other), Some(ref lte_st)) = (&rule.lte_column, &st.lte_state) {
            let (passed, detail) = if lte_st.incompatible {
                (
                    false,
                    format!(
                        "incompatible column types for comparison: {} vs {}",
                        st.dtype, lte_st.target_dtype
                    ),
                )
            } else if lte_st.violations > 0 && lte_st.non_finite > 0 {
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
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("lte_column {other}"),
                dimension: rule.dimension.unwrap_or(DqDimension::Consistency),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if let (Some(ref other), Some(ref gte_st)) = (&rule.gte_column, &st.gte_state) {
            let (passed, detail) = if gte_st.incompatible {
                (
                    false,
                    format!(
                        "incompatible column types for comparison: {} vs {}",
                        st.dtype, gte_st.target_dtype
                    ),
                )
            } else if gte_st.violations > 0 && gte_st.non_finite > 0 {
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
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("gte_column {other}"),
                dimension: rule.dimension.unwrap_or(DqDimension::Consistency),
                severity,
                rationale: rationale.clone(),
                passed,
                detail,
            });
        }

        if let Some(max_age) = rule.max_age_days {
            let (passed, detail) = if !st.is_temporal {
                (false, format!("non-temporal column type ({})", st.dtype))
            } else {
                match st.max_day {
                    Some(max_day) => {
                        let age = as_of_day as i64 - max_day as i64;
                        if age < 0 {
                            (
                                false,
                                format!(
                                    "latest {} is {} day(s) after {} (future date exceeds as_of)",
                                    format_epoch_days(max_day),
                                    -age,
                                    format_epoch_days(as_of_day)
                                ),
                            )
                        } else {
                            (
                                age <= max_age as i64,
                                format!(
                                    "latest {} is {age} day(s) before {} (max {max_age})",
                                    format_epoch_days(max_day),
                                    format_epoch_days(as_of_day)
                                ),
                            )
                        }
                    }
                    None => (false, "no non-null dates available".to_string()),
                }
            };
            results.push(RuleResult {
                column: rule.column.clone(),
                check: format!("max_age_days <= {max_age}"),
                dimension: rule.dimension.unwrap_or(DqDimension::Timeliness),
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
            st.nulls += col.null_count();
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
            } else if matches!(
                st.dtype,
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Boolean
                    | DataType::Dictionary(_, _)
            ) && !st.format_error
                && !st.distinct_capped
            {
                match ArrayFormatter::try_new(col.as_ref(), &fmt_opts) {
                    Ok(formatter) => {
                        for row in 0..n {
                            if col.is_null(row) {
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
}
