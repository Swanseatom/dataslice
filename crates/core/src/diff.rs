use std::collections::{HashMap, HashSet};
use std::path::Path;

use arrow::array::{
    Array, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Schema, TimeUnit};
use rayon::prelude::*;
use serde::Serialize;

use crate::arrow_ext::format_epoch_days;
use crate::io::{open_batches, open_batches_projected};
use crate::stats::tdigest::TDigest;
use crate::stats::{
    compute_ks, compute_ks_tdigest, compute_psi, compute_psi_tdigest, detect_scale_shift,
    summarize_numeric, summarize_numeric_streaming, NonFiniteCounts, StreamingMoments,
};
use crate::{Error, Result};

const DEFAULT_PSI_BINS: usize = 10;
const DEFAULT_TDIGEST_COMPRESSION: f64 = 150.0;
const MAX_CATEGORICAL_DISTINCT: usize = 1_001;
const MS_PER_DAY: i64 = 86_400_000;
const FLOAT_REL_TOL: f64 = 1e-6;
const FLOAT_ABS_TOL: f64 = 1e-9;

#[derive(Debug, Clone, Serialize)]
pub struct SchemaColumn {
    pub name: String,
    pub dtype: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TypeChange {
    pub name: String,
    pub left_dtype: String,
    pub right_dtype: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchemaDiff {
    pub has_changes: bool,
    pub added_columns: Vec<SchemaColumn>,
    pub removed_columns: Vec<SchemaColumn>,
    pub type_changes: Vec<TypeChange>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NumericDrift {
    pub column: String,
    pub left_null_pct: f64,
    pub right_null_pct: f64,
    pub null_pct_delta: f64,
    pub left_mean: Option<f64>,
    pub right_mean: Option<f64>,
    pub left_p50: Option<f64>,
    pub right_p50: Option<f64>,
    pub left_p99: Option<f64>,
    pub right_p99: Option<f64>,
    pub psi: Option<f64>,
    pub ks: Option<f64>,
    pub scale_shift_ratio: Option<f64>,
    pub total_finite_loss: bool,
    pub flags: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CategoryDrift {
    pub column: String,
    pub left_distinct: usize,
    pub right_distinct: usize,
    pub added_labels: Vec<String>,
    pub removed_labels: Vec<String>,
    pub max_share_delta_pct: f64,
    pub flags: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DateCoverageDiff {
    pub column: String,
    pub left_min: Option<String>,
    pub left_max: Option<String>,
    pub right_min: Option<String>,
    pub right_max: Option<String>,
    pub left_distinct_days: usize,
    pub right_distinct_days: usize,
    pub added_days: usize,
    pub removed_days: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnRestatement {
    pub column: String,
    pub changed_rows: usize,
    pub changed_pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestatementReport {
    pub key_column: String,
    pub overlapping_keys: usize,
    pub left_only_keys: usize,
    pub right_only_keys: usize,
    pub duplicate_left_keys: usize,
    pub duplicate_right_keys: usize,
    pub changed_keys: usize,
    pub changed_pct: f64,
    pub column_changes: Vec<ColumnRestatement>,
}

#[derive(Debug, Clone, Default)]
pub struct DiffOptions<'a> {
    pub key: Option<&'a str>,
    pub date_col: Option<&'a str>,
    pub streaming: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiffReport {
    pub left_path: String,
    pub right_path: String,
    pub left_rows: usize,
    pub right_rows: usize,
    pub row_delta: i64,
    pub row_delta_pct: f64,
    pub streaming: bool,
    pub schema_diff: SchemaDiff,
    pub numeric_drifts: Vec<NumericDrift>,
    pub category_drifts: Vec<CategoryDrift>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_coverage_diff: Option<DateCoverageDiff>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restatements: Option<RestatementReport>,
}

impl DiffReport {
    /// Maximum PSI across all compared numeric columns, if any.
    pub fn max_psi(&self) -> Option<f64> {
        self.numeric_drifts
            .iter()
            .filter_map(|d| d.psi)
            .fold(None, |acc, v| Some(acc.map_or(v, |m| m.max(v))))
    }

    /// True if any numeric column lost all finite values between left and right.
    pub fn has_total_finite_loss(&self) -> bool {
        self.numeric_drifts.iter().any(|d| d.total_finite_loss)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColKind {
    Numeric,
    Categorical,
    Temporal,
    Other,
}

fn classify_type(dt: &DataType) -> ColKind {
    match dt {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64 => ColKind::Numeric,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => ColKind::Categorical,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => ColKind::Temporal,
        _ => ColKind::Other,
    }
}

#[derive(Debug, Clone)]
enum CellVal {
    Null,
    Int(i128),
    Float(f64),
    Str(String),
    EpochNs(i128),
    Bool(bool),
    Unformattable,
}

impl CellVal {
    fn approx_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => {
                if a.is_nan() && b.is_nan() {
                    return true;
                }
                if a == b {
                    // Handles exact equality including +Inf == +Inf and -Inf == -Inf.
                    return true;
                }
                let diff = (a - b).abs();
                let scale = a.abs().max(b.abs());
                diff.is_finite() && diff <= FLOAT_ABS_TOL.max(FLOAT_REL_TOL * scale)
            }
            (Self::Int(i), Self::Float(f)) | (Self::Float(f), Self::Int(i)) => {
                if !f.is_finite() {
                    return false;
                }
                let a = *i as f64;
                if a == *f {
                    return true;
                }
                let diff = (a - f).abs();
                let scale = a.abs().max(f.abs());
                diff.is_finite() && diff <= FLOAT_ABS_TOL.max(FLOAT_REL_TOL * scale)
            }
            (Self::Str(a), Self::Str(b)) => a == b,
            (Self::EpochNs(a), Self::EpochNs(b)) => a == b,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Unformattable, Self::Unformattable) => false,
            _ => false,
        }
    }
}

enum NumericAcc {
    Exact(Vec<f64>),
    Streaming {
        digest: TDigest,
        moments: StreamingMoments,
    },
}

struct NumericBuf {
    nulls: usize,
    acc: NumericAcc,
    non_finite: NonFiniteCounts,
}

impl NumericBuf {
    fn new(streaming: bool) -> Self {
        let acc = if streaming {
            NumericAcc::Streaming {
                digest: TDigest::new(DEFAULT_TDIGEST_COMPRESSION),
                moments: StreamingMoments::default(),
            }
        } else {
            NumericAcc::Exact(Vec::new())
        };
        Self {
            nulls: 0,
            acc,
            non_finite: NonFiniteCounts::default(),
        }
    }
}

struct CatBuf {
    counts: HashMap<String, usize>,
    non_null: usize,
}

struct DatasetData {
    rows: usize,
    numeric: HashMap<String, NumericBuf>,
    categorical: HashMap<String, CatBuf>,
    dates: HashSet<i32>,
    keyed_rows: Option<HashMap<String, Vec<CellVal>>>,
    duplicate_keys: usize,
}

fn push_num(v: f64, buf: &mut NumericBuf) {
    if v.is_nan() {
        buf.non_finite.nan += 1;
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            buf.non_finite.pos_inf += 1;
        } else {
            buf.non_finite.neg_inf += 1;
        }
    } else {
        match &mut buf.acc {
            NumericAcc::Exact(finite) => finite.push(v),
            NumericAcc::Streaming { digest, moments } => {
                digest.add(v);
                moments.push(v);
            }
        }
    }
}

fn extract_num(array: &dyn Array, row: usize) -> Option<f64> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| a.value(row)),
        DataType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| a.value(row) as f64),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| a.value(row) as f64),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| a.value(row) as f64),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row) as f64),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row) as f64),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| a.value(row) as f64),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| a.value(row) as f64),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row) as f64),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row) as f64),
        _ => None,
    }
}

fn extract_str(array: &dyn Array, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row).to_string()),
        _ => None,
    }
}

fn extract_day(array: &dyn Array, row: usize) -> Option<i32> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| a.value(row)),
        DataType::Date64 => array
            .as_any()
            .downcast_ref::<Date64Array>()
            .map(|a| a.value(row).div_euclid(MS_PER_DAY) as i32),
        DataType::Timestamp(unit, _) => {
            let secs = 86_400_i64;
            match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .map(|a| a.value(row).div_euclid(secs) as i32),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .map(|a| a.value(row).div_euclid(secs * 1_000) as i32),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .map(|a| a.value(row).div_euclid(secs * 1_000_000) as i32),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .map(|a| a.value(row).div_euclid(secs * 1_000_000_000) as i32),
            }
        }
        _ => None,
    }
}

fn extract_epoch_ns(array: &dyn Array, row: usize) -> Option<i128> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| a.value(row) as i128 * 86_400_000_000_000),
        DataType::Date64 => array
            .as_any()
            .downcast_ref::<Date64Array>()
            .map(|a| a.value(row) as i128 * 1_000_000),
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .map(|a| a.value(row) as i128 * 1_000_000_000),
            TimeUnit::Millisecond => array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .map(|a| a.value(row) as i128 * 1_000_000),
            TimeUnit::Microsecond => array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .map(|a| a.value(row) as i128 * 1_000),
            TimeUnit::Nanosecond => array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .map(|a| a.value(row) as i128),
        },
        _ => None,
    }
}

fn extract_cell(array: &dyn Array, row: usize, fmt: Option<&ArrayFormatter<'_>>) -> CellVal {
    if array.is_null(row) {
        return CellVal::Null;
    }
    match array.data_type() {
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .map_or(CellVal::Null, |a| CellVal::Float(a.value(row))),
        DataType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .map_or(CellVal::Null, |a| CellVal::Float(a.value(row) as f64)),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map_or(CellVal::Null, |a| CellVal::Int(a.value(row) as i128)),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            extract_str(array, row).map_or(CellVal::Null, CellVal::Str)
        }
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            extract_epoch_ns(array, row).map_or(CellVal::Null, CellVal::EpochNs)
        }
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map_or(CellVal::Null, |a| CellVal::Bool(a.value(row))),
        _ => match fmt {
            Some(f) => CellVal::Str(f.value(row).to_string()),
            None => CellVal::Unformattable,
        },
    }
}

fn read_dataset(
    path: &Path,
    common_numeric: &[String],
    common_cat: &[String],
    date_col: Option<&str>,
    key_col: Option<&str>,
    compare_cols: &[String],
    streaming: bool,
) -> Result<DatasetData> {
    let mut wanted: Vec<&str> = Vec::new();
    for name in common_numeric {
        wanted.push(name.as_str());
    }
    for name in common_cat {
        wanted.push(name.as_str());
    }
    if let Some(dc) = date_col {
        wanted.push(dc);
    }
    if let Some(kc) = key_col {
        wanted.push(kc);
        for name in compare_cols {
            wanted.push(name.as_str());
        }
    }
    let stream = open_batches_projected(path, &wanted)?;
    let schema = stream.schema.clone();

    let num_indices: Vec<(String, usize)> = common_numeric
        .iter()
        .filter_map(|name| schema.index_of(name).ok().map(|i| (name.clone(), i)))
        .collect();
    let cat_indices: Vec<(String, usize)> = common_cat
        .iter()
        .filter_map(|name| schema.index_of(name).ok().map(|i| (name.clone(), i)))
        .collect();
    let date_idx = date_col.and_then(|c| schema.index_of(c).ok());
    let key_idx = key_col.and_then(|c| schema.index_of(c).ok());
    let cmp_indices: Vec<usize> = if key_idx.is_some() {
        compare_cols
            .iter()
            .filter_map(|name| schema.index_of(name).ok())
            .collect()
    } else {
        Vec::new()
    };

    let mut numeric: HashMap<String, NumericBuf> = num_indices
        .iter()
        .map(|(name, _)| (name.clone(), NumericBuf::new(streaming)))
        .collect();
    let mut categorical: HashMap<String, CatBuf> = cat_indices
        .iter()
        .map(|(name, _)| {
            (
                name.clone(),
                CatBuf {
                    counts: HashMap::new(),
                    non_null: 0,
                },
            )
        })
        .collect();
    let mut dates = HashSet::new();
    let mut keyed_rows = key_idx.map(|_| HashMap::new());
    let mut duplicate_keys = 0usize;
    let mut rows = 0usize;
    let fmt_opts = FormatOptions::default();

    for batch_res in stream {
        let batch = batch_res?;
        let n = batch.num_rows();
        rows += n;

        for (name, idx) in &num_indices {
            let col = batch.column(*idx);
            let buf = numeric.get_mut(name).unwrap();
            buf.nulls += col.logical_null_count();
            for row in 0..n {
                if let Some(v) = extract_num(col.as_ref(), row) {
                    push_num(v, buf);
                }
            }
        }

        for (name, idx) in &cat_indices {
            let col = batch.column(*idx);
            let buf = categorical.get_mut(name).unwrap();
            for row in 0..n {
                if let Some(s) = extract_str(col.as_ref(), row) {
                    buf.non_null += 1;
                    if let Some(c) = buf.counts.get_mut(&s) {
                        *c += 1;
                    } else if buf.counts.len() < MAX_CATEGORICAL_DISTINCT {
                        buf.counts.insert(s, 1);
                    }
                }
            }
        }

        if let Some(idx) = date_idx {
            let col = batch.column(idx);
            for row in 0..n {
                if let Some(d) = extract_day(col.as_ref(), row) {
                    dates.insert(d);
                }
            }
        }

        if let (Some(k_idx), Some(map)) = (key_idx, keyed_rows.as_mut()) {
            let k_col = batch.column(k_idx);
            let k_fmt = ArrayFormatter::try_new(k_col.as_ref(), &fmt_opts)?;
            let cmp_fmts: Vec<Option<ArrayFormatter<'_>>> = cmp_indices
                .iter()
                .map(|&ci| {
                    let col = batch.column(ci);
                    match col.data_type() {
                        DataType::Float64
                        | DataType::Float32
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Boolean => None,
                        _ => ArrayFormatter::try_new(col.as_ref(), &fmt_opts).ok(),
                    }
                })
                .collect();
            for row in 0..n {
                if k_col.is_null(row) {
                    continue;
                }
                let k = k_fmt.value(row).to_string();
                let vals: Vec<CellVal> = cmp_indices
                    .iter()
                    .zip(cmp_fmts.iter())
                    .map(|(&ci, fmt)| extract_cell(batch.column(ci).as_ref(), row, fmt.as_ref()))
                    .collect();
                if map.insert(k, vals).is_some() {
                    duplicate_keys += 1;
                }
            }
        }
    }

    Ok(DatasetData {
        rows,
        numeric,
        categorical,
        dates,
        keyed_rows,
        duplicate_keys,
    })
}

fn diff_schemas(left: &Schema, right: &Schema) -> SchemaDiff {
    let mut added_columns = Vec::new();
    let mut removed_columns = Vec::new();
    let mut type_changes = Vec::new();

    for f in left.fields() {
        match right.field_with_name(f.name()) {
            Ok(rf) => {
                if f.data_type() != rf.data_type() {
                    type_changes.push(TypeChange {
                        name: f.name().clone(),
                        left_dtype: format!("{}", f.data_type()),
                        right_dtype: format!("{}", rf.data_type()),
                    });
                }
            }
            Err(_) => removed_columns.push(SchemaColumn {
                name: f.name().clone(),
                dtype: format!("{}", f.data_type()),
            }),
        }
    }

    for f in right.fields() {
        if left.field_with_name(f.name()).is_err() {
            added_columns.push(SchemaColumn {
                name: f.name().clone(),
                dtype: format!("{}", f.data_type()),
            });
        }
    }

    let has_changes =
        !added_columns.is_empty() || !removed_columns.is_empty() || !type_changes.is_empty();

    SchemaDiff {
        has_changes,
        added_columns,
        removed_columns,
        type_changes,
    }
}

pub fn diff_files(
    left: &Path,
    right: &Path,
    key: Option<&str>,
    date_col: Option<&str>,
) -> Result<DiffReport> {
    diff_files_with_options(
        left,
        right,
        &DiffOptions {
            key,
            date_col,
            streaming: false,
        },
    )
}

pub fn diff_files_with_options(
    left: &Path,
    right: &Path,
    options: &DiffOptions<'_>,
) -> Result<DiffReport> {
    let key = options.key;
    let date_col = options.date_col;
    let streaming = options.streaming;

    let left_schema = open_batches(left)?.schema;
    let right_schema = open_batches(right)?.schema;

    if let Some(k) = key {
        if left_schema.index_of(k).is_err() || right_schema.index_of(k).is_err() {
            return Err(Error::ColumnNotFound(k.to_string()));
        }
    }
    if let Some(dc) = date_col {
        if left_schema.index_of(dc).is_err() || right_schema.index_of(dc).is_err() {
            return Err(Error::ColumnNotFound(dc.to_string()));
        }
    }

    let schema_diff = diff_schemas(&left_schema, &right_schema);

    let mut common_numeric = Vec::new();
    let mut common_cat = Vec::new();
    let mut compare_cols = Vec::new();

    for f in left_schema.fields() {
        if let Ok(rf) = right_schema.field_with_name(f.name()) {
            let lk = classify_type(f.data_type());
            let rk = classify_type(rf.data_type());
            if key != Some(f.name().as_str()) {
                compare_cols.push(f.name().clone());
            }
            if lk == ColKind::Numeric && rk == ColKind::Numeric {
                common_numeric.push(f.name().clone());
            } else if lk == ColKind::Categorical
                && rk == ColKind::Categorical
                && key != Some(f.name().as_str())
            {
                common_cat.push(f.name().clone());
            }
        }
    }

    let (l_res, r_res) = rayon::join(
        || {
            read_dataset(
                left,
                &common_numeric,
                &common_cat,
                date_col,
                key,
                &compare_cols,
                streaming,
            )
        },
        || {
            read_dataset(
                right,
                &common_numeric,
                &common_cat,
                date_col,
                key,
                &compare_cols,
                streaming,
            )
        },
    );
    let mut left_data = l_res?;
    let mut right_data = r_res?;
    let dup_left_keys = left_data.duplicate_keys;
    let dup_right_keys = right_data.duplicate_keys;

    let left_rows = left_data.rows;
    let right_rows = right_data.rows;
    let row_delta = right_rows as i64 - left_rows as i64;
    let row_delta_pct = if left_rows > 0 {
        (row_delta as f64 / left_rows as f64) * 100.0
    } else {
        0.0
    };

    // Parallelize numeric drift calculations across columns using rayon.
    let numeric_pairs: Vec<(String, NumericBuf, NumericBuf)> = common_numeric
        .into_iter()
        .map(|name| {
            let l = left_data.numeric.remove(&name).unwrap();
            let r = right_data.numeric.remove(&name).unwrap();
            (name, l, r)
        })
        .collect();

    let numeric_drifts: Vec<NumericDrift> = numeric_pairs
        .into_par_iter()
        .map(|(column, l, r)| {
            let left_null_pct = if left_rows > 0 {
                (l.nulls as f64 / left_rows as f64) * 100.0
            } else {
                0.0
            };
            let right_null_pct = if right_rows > 0 {
                (r.nulls as f64 / right_rows as f64) * 100.0
            } else {
                0.0
            };
            let null_pct_delta = right_null_pct - left_null_pct;

            let (l_summary, r_summary, psi, ks) = match (l.acc, r.acc) {
                (NumericAcc::Exact(mut lf), NumericAcc::Exact(mut rf)) => {
                    let ls = summarize_numeric(&mut lf, l.non_finite);
                    let rs = summarize_numeric(&mut rf, r.non_finite);
                    let psi = compute_psi(&lf, &rf, DEFAULT_PSI_BINS);
                    let ks = compute_ks(&lf, &rf);
                    (ls, rs, psi, ks)
                }
                (
                    NumericAcc::Streaming {
                        mut digest,
                        moments: lm,
                    },
                    NumericAcc::Streaming {
                        digest: mut rd,
                        moments: rm,
                    },
                ) => {
                    let psi = compute_psi_tdigest(&mut digest, &mut rd, DEFAULT_PSI_BINS);
                    let ks = compute_ks_tdigest(&mut digest, &mut rd);
                    let ls = summarize_numeric_streaming(digest, &lm, l.non_finite, &[]);
                    let rs = summarize_numeric_streaming(rd, &rm, r.non_finite, &[]);
                    (ls, rs, psi, ks)
                }
                _ => unreachable!("left and right diff accumulators always use the same mode"),
            };
            let scale_shift_ratio = detect_scale_shift(&l_summary, &r_summary);

            let total_finite_loss = l_summary.finite_count > 0 && r_summary.finite_count == 0;
            let mut flags = Vec::new();
            if total_finite_loss {
                flags.push("all finite values lost (100% NULL/NaN/Inf)".to_string());
            }
            if let Some(ratio) = scale_shift_ratio {
                flags.push(format!("scale shift x{ratio:.2}"));
            }
            if let Some(p) = psi {
                if p >= 0.25 {
                    flags.push(format!("high PSI ({p:.3})"));
                } else if p >= 0.1 {
                    flags.push(format!("moderate PSI ({p:.3})"));
                }
            }
            if null_pct_delta.abs() >= 1.0 {
                flags.push(format!("null shift {null_pct_delta:+.1}pp"));
            }

            NumericDrift {
                column,
                left_null_pct,
                right_null_pct,
                null_pct_delta,
                left_mean: l_summary.mean,
                right_mean: r_summary.mean,
                left_p50: l_summary.p50,
                right_p50: r_summary.p50,
                left_p99: l_summary.p99,
                right_p99: r_summary.p99,
                psi,
                ks,
                scale_shift_ratio,
                total_finite_loss,
                flags,
            }
        })
        .collect();

    // Category drift
    let mut category_drifts = Vec::new();
    for name in common_cat {
        let l = left_data.categorical.remove(&name).unwrap();
        let r = right_data.categorical.remove(&name).unwrap();

        // Skip very high-cardinality ID-like columns from category drift spam.
        if l.counts.len() > 1_000 || r.counts.len() > 1_000 {
            continue;
        }

        let mut added_labels: Vec<String> = r
            .counts
            .keys()
            .filter(|k| !l.counts.contains_key(*k))
            .cloned()
            .collect();
        added_labels.sort();
        let mut removed_labels: Vec<String> = l
            .counts
            .keys()
            .filter(|k| !r.counts.contains_key(*k))
            .cloned()
            .collect();
        removed_labels.sort();

        let all_keys: HashSet<&String> = l.counts.keys().chain(r.counts.keys()).collect();
        let mut max_share_delta_pct = 0.0_f64;
        for k in all_keys {
            let ls = if l.non_null > 0 {
                (*l.counts.get(k).unwrap_or(&0) as f64 / l.non_null as f64) * 100.0
            } else {
                0.0
            };
            let rs = if r.non_null > 0 {
                (*r.counts.get(k).unwrap_or(&0) as f64 / r.non_null as f64) * 100.0
            } else {
                0.0
            };
            let delta = (rs - ls).abs();
            if delta > max_share_delta_pct {
                max_share_delta_pct = delta;
            }
        }

        let mut flags = Vec::new();
        if !added_labels.is_empty() {
            flags.push(format!("+{} new labels", added_labels.len()));
        }
        if !removed_labels.is_empty() {
            flags.push(format!("-{} removed labels", removed_labels.len()));
        }
        if max_share_delta_pct >= 5.0 {
            flags.push(format!("max share Δ {max_share_delta_pct:.1}pp"));
        }

        category_drifts.push(CategoryDrift {
            column: name,
            left_distinct: l.counts.len(),
            right_distinct: r.counts.len(),
            added_labels,
            removed_labels,
            max_share_delta_pct,
            flags,
        });
    }

    // Date coverage diff
    let date_coverage_diff = date_col.map(|col| {
        let left_min = left_data.dates.iter().copied().min().map(format_epoch_days);
        let left_max = left_data.dates.iter().copied().max().map(format_epoch_days);
        let right_min = right_data
            .dates
            .iter()
            .copied()
            .min()
            .map(format_epoch_days);
        let right_max = right_data
            .dates
            .iter()
            .copied()
            .max()
            .map(format_epoch_days);
        let added_days = right_data.dates.difference(&left_data.dates).count();
        let removed_days = left_data.dates.difference(&right_data.dates).count();

        DateCoverageDiff {
            column: col.to_string(),
            left_min,
            left_max,
            right_min,
            right_max,
            left_distinct_days: left_data.dates.len(),
            right_distinct_days: right_data.dates.len(),
            added_days,
            removed_days,
        }
    });

    // Keyed historical restatement check
    let restatements = if let (Some(k_col), Some(l_map), Some(r_map)) =
        (key, left_data.keyed_rows, right_data.keyed_rows)
    {
        let mut overlapping_keys = 0usize;
        let mut left_only_keys = 0usize;
        let mut changed_keys = 0usize;
        let mut col_changed = vec![0usize; compare_cols.len()];

        for (k, lv) in &l_map {
            match r_map.get(k) {
                None => left_only_keys += 1,
                Some(rv) => {
                    overlapping_keys += 1;
                    let mut row_changed = false;
                    for (i, (a, b)) in lv.iter().zip(rv.iter()).enumerate() {
                        if !a.approx_eq(b) {
                            col_changed[i] += 1;
                            row_changed = true;
                        }
                    }
                    if row_changed {
                        changed_keys += 1;
                    }
                }
            }
        }
        let right_only_keys = r_map.len().saturating_sub(overlapping_keys);
        let changed_pct = if overlapping_keys > 0 {
            (changed_keys as f64 / overlapping_keys as f64) * 100.0
        } else {
            0.0
        };

        let column_changes = compare_cols
            .into_iter()
            .zip(col_changed)
            .filter_map(|(column, changed_rows)| {
                if changed_rows > 0 {
                    Some(ColumnRestatement {
                        column,
                        changed_rows,
                        changed_pct: (changed_rows as f64 / overlapping_keys.max(1) as f64) * 100.0,
                    })
                } else {
                    None
                }
            })
            .collect();

        Some(RestatementReport {
            key_column: k_col.to_string(),
            overlapping_keys,
            left_only_keys,
            right_only_keys,
            duplicate_left_keys: dup_left_keys,
            duplicate_right_keys: dup_right_keys,
            changed_keys,
            changed_pct,
            column_changes,
        })
    } else {
        None
    };

    Ok(DiffReport {
        left_path: left.display().to_string(),
        right_path: right.display().to_string(),
        left_rows,
        right_rows,
        row_delta,
        row_delta_pct,
        streaming,
        schema_diff,
        numeric_drifts,
        category_drifts,
        date_coverage_diff,
        restatements,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::RecordBatch;
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::fs::File;
    use std::sync::Arc;

    fn write_pq(path: &Path, schema: Arc<Schema>, batch: &RecordBatch) {
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn detects_schema_scale_category_and_restatement_drift() {
        let dir = std::env::temp_dir();
        let left_path = dir.join("dataslice_diff_left.parquet");
        let right_path = dir.join("dataslice_diff_right.parquet");

        let s1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("seg", DataType::Utf8, false),
            Field::new("spread", DataType::Float64, false),
            Field::new("ead", DataType::Float32, false),
        ]));
        let b1 = RecordBatch::try_new(
            s1.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A", "B", "C", "D"])),
                Arc::new(StringArray::from(vec!["CORP", "CORP", "RETAIL", "BANK"])),
                Arc::new(Float64Array::from(vec![0.01, 0.02, 0.03, 0.04])),
                Arc::new(Float32Array::from(vec![100.0, 200.0, 300.0, 400.0])),
            ],
        )
        .unwrap();
        write_pq(&left_path, s1, &b1);

        let s2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("seg", DataType::Utf8, false),
            Field::new("spread", DataType::Float64, false),
            Field::new("ead", DataType::Float64, false),
            Field::new("extra", DataType::Float64, true),
        ]));
        let b2 = RecordBatch::try_new(
            s2.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A", "B", "C", "D", "E"])),
                Arc::new(StringArray::from(vec![
                    "CORPORATE",
                    "CORPORATE",
                    "RETAIL",
                    "BANK",
                    "BANK",
                ])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0])),
                Arc::new(Float64Array::from(vec![100.0, 250.0, 300.0, 400.0, 500.0])),
                Arc::new(Float64Array::from(vec![
                    None,
                    Some(0.1),
                    Some(0.2),
                    None,
                    None,
                ])),
            ],
        )
        .unwrap();
        write_pq(&right_path, s2, &b2);

        let report = diff_files(&left_path, &right_path, Some("id"), None).unwrap();
        assert_eq!(report.left_rows, 4);
        assert_eq!(report.right_rows, 5);
        assert!(report.schema_diff.has_changes);
        assert_eq!(report.schema_diff.added_columns.len(), 1);
        assert_eq!(report.schema_diff.type_changes.len(), 1);

        let spread = report
            .numeric_drifts
            .iter()
            .find(|d| d.column == "spread")
            .unwrap();
        assert!(spread.scale_shift_ratio.is_some());
        assert!(spread.psi.unwrap() > 0.5);

        let seg = report
            .category_drifts
            .iter()
            .find(|d| d.column == "seg")
            .unwrap();
        assert_eq!(seg.added_labels, vec!["CORPORATE"]);
        assert_eq!(seg.removed_labels, vec!["CORP"]);

        let rest = report.restatements.unwrap();
        assert_eq!(rest.overlapping_keys, 4);
        assert_eq!(rest.right_only_keys, 1);
        let ead_rest = rest
            .column_changes
            .iter()
            .find(|c| c.column == "ead")
            .unwrap();
        assert_eq!(ead_rest.changed_rows, 1);

        let _ = std::fs::remove_file(&left_path);
        let _ = std::fs::remove_file(&right_path);
    }

    #[test]
    fn streaming_diff_agrees_with_exact_diff() {
        let dir = std::env::temp_dir();
        let left_path = dir.join("dataslice_sdiff_left.parquet");
        let right_path = dir.join("dataslice_sdiff_right.parquet");

        let n = 1_500usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("spread", DataType::Float64, false),
            Field::new("pnl", DataType::Float64, true),
            Field::new("gone", DataType::Float64, true),
        ]));
        let l_spread: Vec<f64> = (1..=n).map(|i| i as f64 * 0.001).collect();
        let r_spread: Vec<f64> = (1..=n).map(|i| i as f64 * 0.1).collect(); // 100x scale shift
        let l_pnl: Vec<Option<f64>> = (0..n).map(|i| Some((i as f64) - 750.0)).collect();
        let r_pnl: Vec<Option<f64>> = (0..n).map(|i| Some((i as f64) - 745.0)).collect();
        let l_gone: Vec<Option<f64>> = (0..n).map(|i| Some(i as f64)).collect();
        let r_gone: Vec<Option<f64>> = vec![None; n];

        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(l_spread)),
                Arc::new(Float64Array::from(l_pnl)),
                Arc::new(Float64Array::from(l_gone)),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(r_spread)),
                Arc::new(Float64Array::from(r_pnl)),
                Arc::new(Float64Array::from(r_gone)),
            ],
        )
        .unwrap();
        write_pq(&left_path, schema.clone(), &b1);
        write_pq(&right_path, schema, &b2);

        let exact = diff_files_with_options(
            &left_path,
            &right_path,
            &DiffOptions {
                key: None,
                date_col: None,
                streaming: false,
            },
        )
        .unwrap();
        let stream = diff_files_with_options(
            &left_path,
            &right_path,
            &DiffOptions {
                key: None,
                date_col: None,
                streaming: true,
            },
        )
        .unwrap();

        assert!(!exact.streaming);
        assert!(stream.streaming);
        assert!(stream.has_total_finite_loss());
        assert_eq!(
            exact.has_total_finite_loss(),
            stream.has_total_finite_loss()
        );

        for name in ["spread", "pnl", "gone"] {
            let e = exact
                .numeric_drifts
                .iter()
                .find(|d| d.column == name)
                .unwrap();
            let s = stream
                .numeric_drifts
                .iter()
                .find(|d| d.column == name)
                .unwrap();
            assert_eq!(e.total_finite_loss, s.total_finite_loss);
            assert!((e.null_pct_delta - s.null_pct_delta).abs() < 1e-9);
            if let (Some(em), Some(sm)) = (e.left_mean, s.left_mean) {
                assert!((em - sm).abs() < 1e-9);
            }
            if let (Some(ep), Some(sp)) = (e.psi, s.psi) {
                assert!(
                    (ep - sp).abs() < 0.15,
                    "{name}: exact psi={ep} stream psi={sp}"
                );
            }
            if let (Some(ek), Some(sk)) = (e.ks, s.ks) {
                assert!(
                    (ek - sk).abs() < 0.05,
                    "{name}: exact ks={ek} stream ks={sk}"
                );
            }
            assert_eq!(e.scale_shift_ratio.is_some(), s.scale_shift_ratio.is_some());
        }

        let _ = std::fs::remove_file(&left_path);
        let _ = std::fs::remove_file(&right_path);
    }

    #[test]
    fn cellval_handles_int_float_widening_and_unformattable() {
        assert!(CellVal::Int(10).approx_eq(&CellVal::Float(10.0)));
        assert!(CellVal::Float(10.0).approx_eq(&CellVal::Int(10)));
        assert!(!CellVal::Int(1_000_000).approx_eq(&CellVal::Int(1_000_001)));
        assert!(CellVal::Float(f64::INFINITY).approx_eq(&CellVal::Float(f64::INFINITY)));
        assert!(!CellVal::Unformattable.approx_eq(&CellVal::Unformattable));
    }
}
