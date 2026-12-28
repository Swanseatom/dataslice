use std::collections::{HashMap, HashSet};
use std::path::Path;

use arrow::array::{
    Array, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};
use serde::Serialize;

use crate::arrow_ext::{count_missing_weekdays, format_epoch_days};
use crate::io::open_batches;
use crate::stats::tdigest::TDigest;
use crate::stats::{
    summarize_numeric, summarize_numeric_streaming, NonFiniteCounts, NumericSummary,
    StreamingMoments, NUMERIC_SENTINELS,
};
use crate::{Error, Result};

const TOP_CATEGORIES: usize = 5;
const MAX_TRACKED_DISTINCT_STRINGS: usize = 200_000;
const MAX_GROUPS: usize = 100;
const DEFAULT_TDIGEST_COMPRESSION: f64 = 150.0;
const STRING_SENTINELS: &[&str] = &[
    "", "NA", "N/A", "na", "n/a", "NULL", "null", "None", "nan", "NaN",
];
const MS_PER_DAY: i64 = 86_400_000;

#[derive(Debug, Clone, Default)]
pub struct ProfileOptions {
    pub date_col: Option<String>,
    pub group_by: Option<String>,
    pub streaming: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ColumnKind {
    Numeric,
    Categorical,
    Temporal,
    Boolean,
    Other,
}

#[derive(Debug, Clone, Serialize)]
pub struct CategoryCount {
    pub value: String,
    pub count: usize,
    pub pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CategoricalSummary {
    pub distinct_count: usize,
    pub distinct_capped: bool,
    pub top_values: Vec<CategoryCount>,
    pub sentinel_hits: Vec<CategoryCount>,
    pub whitespace_count: usize,
    pub case_collisions: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TemporalSummary {
    pub min_date: Option<String>,
    pub max_date: Option<String>,
    pub distinct_days: usize,
    pub span_days: Option<i64>,
    pub missing_days: Option<i64>,
    pub missing_weekdays: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnProfile {
    pub name: String,
    pub dtype: String,
    pub kind: ColumnKind,
    pub total_count: usize,
    pub null_count: usize,
    pub null_pct: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub numeric: Option<NumericSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub categorical: Option<CategoricalSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temporal: Option<TemporalSummary>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DateCoverage {
    pub column: String,
    pub summary: TemporalSummary,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupColumnStats {
    pub column: String,
    pub null_count: usize,
    pub null_pct: f64,
    pub mean: Option<f64>,
    pub p50: Option<f64>,
    pub p99: Option<f64>,
    pub es_99_low: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupSummary {
    pub group: String,
    pub rows: usize,
    pub columns: Vec<GroupColumnStats>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupedProfile {
    pub column: String,
    pub total_groups: usize,
    pub capped: bool,
    pub groups: Vec<GroupSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProfileReport {
    pub path: String,
    pub format: String,
    pub rows: usize,
    pub columns: usize,
    pub streaming: bool,
    pub column_profiles: Vec<ColumnProfile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_coverage: Option<DateCoverage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grouped: Option<GroupedProfile>,
}

enum ColumnAccumulator {
    NumericExact {
        finite: Vec<f64>,
        non_finite: NonFiniteCounts,
    },
    NumericStreaming {
        digest: TDigest,
        moments: StreamingMoments,
        non_finite: NonFiniteCounts,
        sentinel_counts: [usize; NUMERIC_SENTINELS.len()],
    },
    Categorical {
        counts: HashMap<String, usize>,
        distinct_capped: bool,
        whitespace_count: usize,
        sentinel_counts: HashMap<&'static str, usize>,
    },
    Temporal {
        min_day: Option<i32>,
        max_day: Option<i32>,
        days: HashSet<i32>,
    },
    Boolean {
        true_count: usize,
        false_count: usize,
    },
    Other,
}

impl ColumnAccumulator {
    fn for_type(dt: &DataType, streaming: bool) -> (ColumnKind, Self) {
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
            | DataType::Float64 => {
                if streaming {
                    (
                        ColumnKind::Numeric,
                        Self::NumericStreaming {
                            digest: TDigest::new(DEFAULT_TDIGEST_COMPRESSION),
                            moments: StreamingMoments::default(),
                            non_finite: NonFiniteCounts::default(),
                            sentinel_counts: [0usize; NUMERIC_SENTINELS.len()],
                        },
                    )
                } else {
                    (
                        ColumnKind::Numeric,
                        Self::NumericExact {
                            finite: Vec::new(),
                            non_finite: NonFiniteCounts::default(),
                        },
                    )
                }
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (
                ColumnKind::Categorical,
                Self::Categorical {
                    counts: HashMap::new(),
                    distinct_capped: false,
                    whitespace_count: 0,
                    sentinel_counts: HashMap::new(),
                },
            ),
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => (
                ColumnKind::Temporal,
                Self::Temporal {
                    min_day: None,
                    max_day: None,
                    days: HashSet::new(),
                },
            ),
            DataType::Boolean => (
                ColumnKind::Boolean,
                Self::Boolean {
                    true_count: 0,
                    false_count: 0,
                },
            ),
            _ => (ColumnKind::Other, Self::Other),
        }
    }

    fn ingest(&mut self, array: &dyn Array) {
        match self {
            Self::NumericExact { finite, non_finite } => {
                ingest_numeric(array, |v| {
                    if v.is_nan() {
                        non_finite.nan += 1;
                    } else if v.is_infinite() {
                        if v.is_sign_positive() {
                            non_finite.pos_inf += 1;
                        } else {
                            non_finite.neg_inf += 1;
                        }
                    } else {
                        finite.push(v);
                    }
                });
            }
            Self::NumericStreaming {
                digest,
                moments,
                non_finite,
                sentinel_counts,
            } => {
                ingest_numeric(array, |v| {
                    if v.is_nan() {
                        non_finite.nan += 1;
                    } else if v.is_infinite() {
                        if v.is_sign_positive() {
                            non_finite.pos_inf += 1;
                        } else {
                            non_finite.neg_inf += 1;
                        }
                    } else {
                        digest.add(v);
                        moments.push(v);
                        for (i, &s) in NUMERIC_SENTINELS.iter().enumerate() {
                            if v == s {
                                sentinel_counts[i] += 1;
                            }
                        }
                    }
                });
            }
            Self::Categorical {
                counts,
                distinct_capped,
                whitespace_count,
                sentinel_counts,
            } => {
                ingest_strings(
                    array,
                    counts,
                    distinct_capped,
                    whitespace_count,
                    sentinel_counts,
                );
            }
            Self::Temporal {
                min_day,
                max_day,
                days,
            } => {
                ingest_temporal(array, min_day, max_day, days);
            }
            Self::Boolean {
                true_count,
                false_count,
            } => {
                if let Some(arr) = array.as_any().downcast_ref::<BooleanArray>() {
                    for v in arr.iter().flatten() {
                        if v {
                            *true_count += 1;
                        } else {
                            *false_count += 1;
                        }
                    }
                }
            }
            Self::Other => {}
        }
    }
}

macro_rules! ingest_int_array {
    ($array:expr, $ty:ty, $cb:expr) => {
        if let Some(arr) = $array.as_any().downcast_ref::<$ty>() {
            for v in arr.iter().flatten() {
                $cb(v as f64);
            }
            return;
        }
    };
}

fn ingest_numeric(array: &dyn Array, mut cb: impl FnMut(f64)) {
    match array.data_type() {
        DataType::Float64 => {
            if let Some(arr) = array.as_any().downcast_ref::<Float64Array>() {
                for v in arr.iter().flatten() {
                    cb(v);
                }
            }
        }
        DataType::Float32 => {
            if let Some(arr) = array.as_any().downcast_ref::<Float32Array>() {
                for v in arr.iter().flatten() {
                    cb(v as f64);
                }
            }
        }
        DataType::Int8 => ingest_int_array!(array, Int8Array, cb),
        DataType::Int16 => ingest_int_array!(array, Int16Array, cb),
        DataType::Int32 => ingest_int_array!(array, Int32Array, cb),
        DataType::Int64 => ingest_int_array!(array, Int64Array, cb),
        DataType::UInt8 => ingest_int_array!(array, UInt8Array, cb),
        DataType::UInt16 => ingest_int_array!(array, UInt16Array, cb),
        DataType::UInt32 => ingest_int_array!(array, UInt32Array, cb),
        DataType::UInt64 => ingest_int_array!(array, UInt64Array, cb),
        _ => {}
    }
}

fn extract_num(array: &dyn Array, row: usize) -> Option<f64> {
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
    v.is_finite().then_some(v)
}

fn extract_group_key(array: &dyn Array, row: usize) -> String {
    if array.is_null(row) {
        return "<null>".to_string();
    }
    match array.data_type() {
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| format_epoch_days(a.value(row)))
            .unwrap_or_default(),
        _ => "<other>".to_string(),
    }
}

fn record_string(
    s: &str,
    counts: &mut HashMap<String, usize>,
    distinct_capped: &mut bool,
    whitespace_count: &mut usize,
    sentinel_counts: &mut HashMap<&'static str, usize>,
) {
    if !s.is_empty() && s.trim() != s {
        *whitespace_count += 1;
    }
    for &sentinel in STRING_SENTINELS {
        if s == sentinel {
            *sentinel_counts.entry(sentinel).or_insert(0) += 1;
            break;
        }
    }
    if let Some(c) = counts.get_mut(s) {
        *c += 1;
    } else if counts.len() < MAX_TRACKED_DISTINCT_STRINGS {
        counts.insert(s.to_owned(), 1);
    } else {
        *distinct_capped = true;
    }
}

fn ingest_strings(
    array: &dyn Array,
    counts: &mut HashMap<String, usize>,
    distinct_capped: &mut bool,
    whitespace_count: &mut usize,
    sentinel_counts: &mut HashMap<&'static str, usize>,
) {
    match array.data_type() {
        DataType::Utf8 => {
            if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
                for s in arr.iter().flatten() {
                    record_string(
                        s,
                        counts,
                        distinct_capped,
                        whitespace_count,
                        sentinel_counts,
                    );
                }
            }
        }
        DataType::LargeUtf8 => {
            if let Some(arr) = array.as_any().downcast_ref::<LargeStringArray>() {
                for s in arr.iter().flatten() {
                    record_string(
                        s,
                        counts,
                        distinct_capped,
                        whitespace_count,
                        sentinel_counts,
                    );
                }
            }
        }
        DataType::Utf8View => {
            if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
                for s in arr.iter().flatten() {
                    record_string(
                        s,
                        counts,
                        distinct_capped,
                        whitespace_count,
                        sentinel_counts,
                    );
                }
            }
        }
        _ => {}
    }
}

fn record_day(
    day: i32,
    min_day: &mut Option<i32>,
    max_day: &mut Option<i32>,
    days: &mut HashSet<i32>,
) {
    *min_day = Some(min_day.map_or(day, |m| m.min(day)));
    *max_day = Some(max_day.map_or(day, |m| m.max(day)));
    days.insert(day);
}

fn ingest_temporal(
    array: &dyn Array,
    min_day: &mut Option<i32>,
    max_day: &mut Option<i32>,
    days: &mut HashSet<i32>,
) {
    match array.data_type() {
        DataType::Date32 => {
            if let Some(arr) = array.as_any().downcast_ref::<Date32Array>() {
                for d in arr.iter().flatten() {
                    record_day(d, min_day, max_day, days);
                }
            }
        }
        DataType::Date64 => {
            if let Some(arr) = array.as_any().downcast_ref::<Date64Array>() {
                for ms in arr.iter().flatten() {
                    record_day(ms.div_euclid(MS_PER_DAY) as i32, min_day, max_day, days);
                }
            }
        }
        DataType::Timestamp(unit, _) => {
            let secs_per_day = 86_400_i64;
            match unit {
                TimeUnit::Second => {
                    if let Some(arr) = array.as_any().downcast_ref::<TimestampSecondArray>() {
                        for v in arr.iter().flatten() {
                            record_day(v.div_euclid(secs_per_day) as i32, min_day, max_day, days);
                        }
                    }
                }
                TimeUnit::Millisecond => {
                    if let Some(arr) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
                        for v in arr.iter().flatten() {
                            record_day(
                                v.div_euclid(secs_per_day * 1_000) as i32,
                                min_day,
                                max_day,
                                days,
                            );
                        }
                    }
                }
                TimeUnit::Microsecond => {
                    if let Some(arr) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                        for v in arr.iter().flatten() {
                            record_day(
                                v.div_euclid(secs_per_day * 1_000_000) as i32,
                                min_day,
                                max_day,
                                days,
                            );
                        }
                    }
                }
                TimeUnit::Nanosecond => {
                    if let Some(arr) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
                        for v in arr.iter().flatten() {
                            record_day(
                                v.div_euclid(secs_per_day * 1_000_000_000) as i32,
                                min_day,
                                max_day,
                                days,
                            );
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

fn find_case_collisions(counts: &HashMap<String, usize>) -> Vec<Vec<String>> {
    if counts.len() > 10_000 {
        return Vec::new();
    }
    let mut groups: HashMap<String, Vec<String>> = HashMap::new();
    for key in counts.keys() {
        let norm = key.trim().to_ascii_lowercase();
        if !norm.is_empty() {
            groups.entry(norm).or_default().push(key.clone());
        }
    }
    let mut collisions: Vec<Vec<String>> = groups
        .into_values()
        .filter(|v| v.len() > 1)
        .map(|mut v| {
            v.sort();
            v
        })
        .collect();
    collisions.sort();
    collisions.truncate(5);
    collisions
}

enum GroupNumBuf {
    Exact(Vec<f64>),
    Streaming {
        digest: TDigest,
        moments: StreamingMoments,
    },
}

struct GroupBucket {
    rows: usize,
    nulls: Vec<usize>,
    nums: Vec<GroupNumBuf>,
}

pub fn profile_file(path: &Path, date_col: Option<&str>) -> Result<ProfileReport> {
    profile_file_with_options(
        path,
        &ProfileOptions {
            date_col: date_col.map(str::to_string),
            group_by: None,
            streaming: false,
        },
    )
}

pub fn profile_file_with_options(path: &Path, opts: &ProfileOptions) -> Result<ProfileReport> {
    let stream = open_batches(path)?;
    let format = stream.format.as_str().to_string();
    let schema = stream.schema.clone();

    if let Some(ref col_name) = opts.date_col {
        if schema.index_of(col_name).is_err() {
            return Err(Error::ColumnNotFound(col_name.clone()));
        }
    }
    let group_idx = match opts.group_by {
        Some(ref col_name) => Some(
            schema
                .index_of(col_name)
                .map_err(|_| Error::ColumnNotFound(col_name.clone()))?,
        ),
        None => None,
    };

    let num_cols = schema.fields().len();
    let mut kinds = Vec::with_capacity(num_cols);
    let mut accs = Vec::with_capacity(num_cols);
    let mut null_counts = vec![0usize; num_cols];
    let mut numeric_indices: Vec<(String, usize)> = Vec::new();

    for (idx, field) in schema.fields().iter().enumerate() {
        let (kind, acc) = ColumnAccumulator::for_type(field.data_type(), opts.streaming);
        if kind == ColumnKind::Numeric {
            numeric_indices.push((field.name().clone(), idx));
        }
        kinds.push(kind);
        accs.push(acc);
    }

    let mut group_buckets: HashMap<String, GroupBucket> = HashMap::new();
    let mut groups_capped = false;
    let mut total_rows = 0usize;

    for batch_res in stream {
        let batch = batch_res?;
        let batch_rows = batch.num_rows();
        total_rows += batch_rows;

        for col_idx in 0..num_cols {
            let col = batch.column(col_idx);
            null_counts[col_idx] += col.null_count();
            accs[col_idx].ingest(col.as_ref());
        }

        if let Some(gi) = group_idx {
            let g_col = batch.column(gi);
            for row in 0..batch_rows {
                let g_key = extract_group_key(g_col.as_ref(), row);
                if !group_buckets.contains_key(&g_key) {
                    if group_buckets.len() >= MAX_GROUPS {
                        groups_capped = true;
                        continue;
                    }
                    let nums = (0..numeric_indices.len())
                        .map(|_| {
                            if opts.streaming {
                                GroupNumBuf::Streaming {
                                    digest: TDigest::new(DEFAULT_TDIGEST_COMPRESSION),
                                    moments: StreamingMoments::default(),
                                }
                            } else {
                                GroupNumBuf::Exact(Vec::new())
                            }
                        })
                        .collect();
                    group_buckets.insert(
                        g_key.clone(),
                        GroupBucket {
                            rows: 0,
                            nulls: vec![0usize; numeric_indices.len()],
                            nums,
                        },
                    );
                }
                if let Some(bucket) = group_buckets.get_mut(&g_key) {
                    bucket.rows += 1;
                    for (pos, (_, ci)) in numeric_indices.iter().enumerate() {
                        let col = batch.column(*ci);
                        if col.is_null(row) {
                            bucket.nulls[pos] += 1;
                        } else if let Some(v) = extract_num(col.as_ref(), row) {
                            match &mut bucket.nums[pos] {
                                GroupNumBuf::Exact(vec) => vec.push(v),
                                GroupNumBuf::Streaming { digest, moments } => {
                                    digest.add(v);
                                    moments.push(v);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let mut column_profiles = Vec::with_capacity(num_cols);
    let mut date_coverage = None;

    for (idx, ((field, kind), acc)) in schema.fields().iter().zip(kinds).zip(accs).enumerate() {
        let null_count = null_counts[idx];
        let null_pct = if total_rows > 0 {
            (null_count as f64 / total_rows as f64) * 100.0
        } else {
            0.0
        };
        let mut warnings = Vec::new();
        if null_pct >= 5.0 {
            warnings.push(format!("elevated nulls ({null_pct:.1}%)"));
        }

        let (numeric, categorical, temporal) = match acc {
            ColumnAccumulator::NumericExact {
                mut finite,
                non_finite,
            } => {
                let summary = summarize_numeric(&mut finite, non_finite);
                push_numeric_warnings(&summary, &mut warnings);
                (Some(summary), None, None)
            }
            ColumnAccumulator::NumericStreaming {
                digest,
                moments,
                non_finite,
                sentinel_counts,
            } => {
                let summary =
                    summarize_numeric_streaming(digest, &moments, non_finite, &sentinel_counts);
                push_numeric_warnings(&summary, &mut warnings);
                (Some(summary), None, None)
            }
            ColumnAccumulator::Categorical {
                counts,
                distinct_capped,
                whitespace_count,
                sentinel_counts,
            } => {
                let non_null = total_rows.saturating_sub(null_count);
                let mut entries: Vec<(String, usize)> =
                    counts.iter().map(|(k, &v)| (k.clone(), v)).collect();
                entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

                let top_values = entries
                    .into_iter()
                    .take(TOP_CATEGORIES)
                    .map(|(value, count)| CategoryCount {
                        value,
                        count,
                        pct: if non_null > 0 {
                            (count as f64 / non_null as f64) * 100.0
                        } else {
                            0.0
                        },
                    })
                    .collect();

                let mut sentinel_hits: Vec<CategoryCount> = sentinel_counts
                    .into_iter()
                    .map(|(s, count)| CategoryCount {
                        value: s.to_string(),
                        count,
                        pct: if non_null > 0 {
                            (count as f64 / non_null as f64) * 100.0
                        } else {
                            0.0
                        },
                    })
                    .collect();
                sentinel_hits.sort_by_key(|a| std::cmp::Reverse(a.count));

                let case_collisions = find_case_collisions(&counts);

                if whitespace_count > 0 {
                    warnings.push(format!(
                        "{whitespace_count} values with leading/trailing whitespace"
                    ));
                }
                if !case_collisions.is_empty() {
                    let sample = case_collisions[0]
                        .iter()
                        .map(|s| format!("{s:?}"))
                        .collect::<Vec<_>>()
                        .join(" vs ");
                    warnings.push(format!("case/whitespace variants: {sample}"));
                }
                for hit in &sentinel_hits {
                    warnings.push(format!(
                        "possible placeholder {:?} ({} rows)",
                        hit.value, hit.count
                    ));
                }
                if !distinct_capped && counts.len() == 1 && non_null > 1 {
                    warnings.push("constant column".to_string());
                }

                (
                    None,
                    Some(CategoricalSummary {
                        distinct_count: counts.len(),
                        distinct_capped,
                        top_values,
                        sentinel_hits,
                        whitespace_count,
                        case_collisions,
                    }),
                    None,
                )
            }
            ColumnAccumulator::Temporal {
                min_day,
                max_day,
                days,
            } => {
                let distinct_days = days.len();
                let (span_days, missing_days, missing_weekdays) = match (min_day, max_day) {
                    (Some(lo), Some(hi)) => {
                        let span = (hi as i64 - lo as i64) + 1;
                        (
                            Some(span),
                            Some(span.saturating_sub(distinct_days as i64)),
                            Some(count_missing_weekdays(&days, lo, hi)),
                        )
                    }
                    _ => (None, None, None),
                };
                if let Some(missing) = missing_weekdays {
                    if missing > 0 {
                        warnings.push(format!("{missing} missing weekdays (Mon-Fri) in span"));
                    }
                } else if let Some(missing) = missing_days {
                    if missing > 0 {
                        warnings.push(format!("{missing} missing calendar days in span"));
                    }
                }
                let summary = TemporalSummary {
                    min_date: min_day.map(format_epoch_days),
                    max_date: max_day.map(format_epoch_days),
                    distinct_days,
                    span_days,
                    missing_days,
                    missing_weekdays,
                };
                if opts.date_col.as_deref() == Some(field.name().as_str()) {
                    date_coverage = Some(DateCoverage {
                        column: field.name().clone(),
                        summary: summary.clone(),
                    });
                }
                (None, None, Some(summary))
            }
            ColumnAccumulator::Boolean {
                true_count,
                false_count,
            } => {
                let non_null = true_count + false_count;
                let distinct_count = usize::from(true_count > 0) + usize::from(false_count > 0);
                let mut top_values = Vec::new();
                if true_count > 0 {
                    top_values.push(CategoryCount {
                        value: "true".to_string(),
                        count: true_count,
                        pct: (true_count as f64 / non_null as f64) * 100.0,
                    });
                }
                if false_count > 0 {
                    top_values.push(CategoryCount {
                        value: "false".to_string(),
                        count: false_count,
                        pct: (false_count as f64 / non_null as f64) * 100.0,
                    });
                }
                top_values.sort_by_key(|a| std::cmp::Reverse(a.count));
                (
                    None,
                    Some(CategoricalSummary {
                        distinct_count,
                        distinct_capped: false,
                        top_values,
                        sentinel_hits: Vec::new(),
                        whitespace_count: 0,
                        case_collisions: Vec::new(),
                    }),
                    None,
                )
            }
            ColumnAccumulator::Other => (None, None, None),
        };

        column_profiles.push(ColumnProfile {
            name: field.name().clone(),
            dtype: format!("{}", field.data_type()),
            kind,
            total_count: total_rows,
            null_count,
            null_pct,
            numeric,
            categorical,
            temporal,
            warnings,
        });
    }

    let grouped = opts.group_by.as_ref().map(|col_name| {
        let total_groups = group_buckets.len();
        let mut groups: Vec<GroupSummary> = group_buckets
            .into_iter()
            .map(|(group, bucket)| {
                let rows = bucket.rows;
                let columns = numeric_indices
                    .iter()
                    .zip(bucket.nulls)
                    .zip(bucket.nums)
                    .map(|(((name, _), null_count), buf)| {
                        let null_pct = if rows > 0 {
                            (null_count as f64 / rows as f64) * 100.0
                        } else {
                            0.0
                        };
                        let (mean, p50, p99, es_99_low) = match buf {
                            GroupNumBuf::Exact(mut vec) => {
                                let s = summarize_numeric(&mut vec, NonFiniteCounts::default());
                                (s.mean, s.p50, s.p99, s.es_99_low)
                            }
                            GroupNumBuf::Streaming {
                                mut digest,
                                moments,
                            } => {
                                let p50 = digest.quantile(0.50);
                                let p99 = digest.quantile(0.99);
                                let es_99_low =
                                    digest.quantile(0.01).and_then(|t| digest.tail_mean_le(t));
                                (moments.mean(), p50, p99, es_99_low)
                            }
                        };
                        GroupColumnStats {
                            column: name.clone(),
                            null_count,
                            null_pct,
                            mean,
                            p50,
                            p99,
                            es_99_low,
                        }
                    })
                    .collect();
                GroupSummary {
                    group,
                    rows,
                    columns,
                }
            })
            .collect();
        groups.sort_by(|a, b| b.rows.cmp(&a.rows).then_with(|| a.group.cmp(&b.group)));
        GroupedProfile {
            column: col_name.clone(),
            total_groups,
            capped: groups_capped,
            groups,
        }
    });

    Ok(ProfileReport {
        path: path.display().to_string(),
        format,
        rows: total_rows,
        columns: num_cols,
        streaming: opts.streaming,
        column_profiles,
        date_coverage,
        grouped,
    })
}

fn push_numeric_warnings(summary: &NumericSummary, warnings: &mut Vec<String>) {
    if summary.nan_count > 0 {
        warnings.push(format!("{} NaN values", summary.nan_count));
    }
    if summary.pos_inf_count > 0 || summary.neg_inf_count > 0 {
        warnings.push(format!(
            "{} +Inf / {} -Inf values",
            summary.pos_inf_count, summary.neg_inf_count
        ));
    }
    for hit in &summary.sentinels {
        warnings.push(format!(
            "possible sentinel {} ({} rows)",
            hit.value, hit.count
        ));
    }
    if summary.finite_count > 1 && summary.min == summary.max {
        warnings.push("constant column".to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Date32Array, RecordBatch};
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::fs::File;
    use std::sync::Arc;

    #[test]
    fn formats_epoch_days_correctly() {
        assert_eq!(format_epoch_days(0), "1970-01-01");
        assert_eq!(format_epoch_days(20_089), "2025-01-01");
    }

    #[test]
    fn profiles_numeric_categorical_and_temporal_columns() {
        let path = std::env::temp_dir().join("dataslice_test_profile.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("as_of_date", DataType::Date32, false),
            Field::new("ccy", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Date32Array::from(vec![20_089, 20_090, 20_092])),
                Arc::new(StringArray::from(vec![
                    Some("USD"),
                    Some("USD "),
                    Some("eur"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(-999.0),
                    Some(10.0),
                    Some(f64::NAN),
                ])),
            ],
        )
        .unwrap();

        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let report = profile_file(&path, Some("as_of_date")).unwrap();
        assert_eq!(report.rows, 3);
        assert_eq!(report.columns, 3);

        let date_cov = report.date_coverage.unwrap();
        assert_eq!(date_cov.summary.min_date.as_deref(), Some("2025-01-01"));
        assert_eq!(date_cov.summary.max_date.as_deref(), Some("2025-01-04"));
        assert_eq!(date_cov.summary.missing_days, Some(1));

        let ccy = report
            .column_profiles
            .iter()
            .find(|c| c.name == "ccy")
            .unwrap();
        let cat = ccy.categorical.as_ref().unwrap();
        assert_eq!(cat.whitespace_count, 1);
        assert!(!cat.case_collisions.is_empty());

        let amount = report
            .column_profiles
            .iter()
            .find(|c| c.name == "amount")
            .unwrap();
        let num = amount.numeric.as_ref().unwrap();
        assert_eq!(num.nan_count, 1);
        assert_eq!(num.sentinels.len(), 1);
        assert_eq!(num.sentinels[0].value, -999.0);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn profiles_with_group_by_and_streaming_mode() {
        let path = std::env::temp_dir().join("dataslice_test_profile_group.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("seg", DataType::Utf8, false),
            Field::new("val", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A", "A", "B", "B"])),
                Arc::new(Float64Array::from(vec![
                    Some(10.0),
                    Some(20.0),
                    Some(100.0),
                    None,
                ])),
            ],
        )
        .unwrap();

        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let report = profile_file_with_options(
            &path,
            &ProfileOptions {
                date_col: None,
                group_by: Some("seg".to_string()),
                streaming: true,
            },
        )
        .unwrap();
        assert!(report.streaming);
        let grouped = report.grouped.unwrap();
        assert_eq!(grouped.total_groups, 2);
        let grp_a = grouped.groups.iter().find(|g| g.group == "A").unwrap();
        assert_eq!(grp_a.rows, 2);
        assert!((grp_a.columns[0].mean.unwrap() - 15.0).abs() < 1e-9);

        let grp_b = grouped.groups.iter().find(|g| g.group == "B").unwrap();
        assert_eq!(grp_b.columns[0].null_count, 1);

        let _ = std::fs::remove_file(&path);
    }
}
