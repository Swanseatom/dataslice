use std::collections::{HashMap, HashSet};
use std::path::Path;

use arrow::array::Array;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use serde::Serialize;

use crate::arrow_ext::{extract_day, format_epoch_days};
use crate::io::open_batches_projected;
use crate::{Error, Result};

const SAMPLE_ORPHAN_LIMIT: usize = 5;

#[derive(Debug, Clone, Serialize)]
pub struct JoinSideStats {
    pub total_rows: usize,
    pub dtype: String,
    pub null_keys: usize,
    pub non_null_keys: usize,
    pub distinct_keys: usize,
    pub whitespace_keys: usize,
    pub duplicate_distinct_keys: usize,
    pub max_multiplicity: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct DateOverlap {
    pub column: String,
    pub left_min: Option<String>,
    pub left_max: Option<String>,
    pub right_min: Option<String>,
    pub right_max: Option<String>,
    pub overlap_days: usize,
    pub has_overlap: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct JoinCheckReport {
    pub left_path: String,
    pub right_path: String,
    pub on: String,
    pub dtype_mismatch: bool,
    pub left: JoinSideStats,
    pub right: JoinSideStats,
    pub matched_left_rows: usize,
    pub matched_left_row_pct: f64,
    pub matched_left_distinct_keys: usize,
    pub unmatched_left_distinct_keys: usize,
    pub sample_orphan_keys: Vec<String>,
    pub estimated_left_join_rows: usize,
    pub fanout_rows: i64,
    pub fanout_pct: f64,
    pub has_fanout: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_overlap: Option<DateOverlap>,
    pub warnings: Vec<String>,
}

struct ScannedSide {
    stats: JoinSideStats,
    counts: HashMap<String, usize>,
    dates: HashSet<i32>,
}

fn scan_side(path: &Path, on: &str, date_col: Option<&str>) -> Result<ScannedSide> {
    let mut wanted = vec![on];
    if let Some(dc) = date_col {
        if dc != on {
            wanted.push(dc);
        }
    }
    let stream = open_batches_projected(path, &wanted)?;
    let schema = stream.schema.clone();

    let key_idx = schema
        .index_of(on)
        .map_err(|_| Error::ColumnNotFound(on.to_string()))?;
    let dtype = format!("{}", schema.field(key_idx).data_type());

    let date_idx = match date_col {
        Some(col) => Some(
            schema
                .index_of(col)
                .map_err(|_| Error::ColumnNotFound(col.to_string()))?,
        ),
        None => None,
    };

    let fmt_opts = FormatOptions::default();
    let mut total_rows = 0usize;
    let mut null_keys = 0usize;
    let mut non_null_keys = 0usize;
    let mut whitespace_keys = 0usize;
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut dates: HashSet<i32> = HashSet::new();

    for batch_res in stream {
        let batch = batch_res?;
        let n = batch.num_rows();
        total_rows += n;
        let key_col = batch.column(key_idx);
        null_keys += key_col.null_count();

        let formatter = ArrayFormatter::try_new(key_col.as_ref(), &fmt_opts)?;
        for row in 0..n {
            if key_col.is_null(row) {
                continue;
            }
            let k = formatter.value(row).to_string();
            non_null_keys += 1;
            if !k.is_empty() && k.trim() != k {
                whitespace_keys += 1;
            }
            *counts.entry(k).or_insert(0) += 1;
        }

        if let Some(di) = date_idx {
            let d_col = batch.column(di);
            for row in 0..n {
                if let Some(d) = extract_day(d_col.as_ref(), row) {
                    dates.insert(d);
                }
            }
        }
    }

    let duplicate_distinct_keys = counts.values().filter(|&&c| c > 1).count();
    let max_multiplicity = counts.values().copied().max().unwrap_or(0);

    let stats = JoinSideStats {
        total_rows,
        dtype,
        null_keys,
        non_null_keys,
        distinct_keys: counts.len(),
        whitespace_keys,
        duplicate_distinct_keys,
        max_multiplicity,
    };

    Ok(ScannedSide {
        stats,
        counts,
        dates,
    })
}

pub fn check_join(
    left: &Path,
    right: &Path,
    on: &str,
    date_col: Option<&str>,
) -> Result<JoinCheckReport> {
    let (l_res, r_res) = rayon::join(
        || scan_side(left, on, date_col),
        || scan_side(right, on, date_col),
    );
    let l = l_res?;
    let r = r_res?;

    let dtype_mismatch = l.stats.dtype != r.stats.dtype;

    let mut matched_left_rows = 0usize;
    let mut matched_left_distinct_keys = 0usize;
    let mut unmatched_left_distinct_keys = 0usize;
    let mut sample_orphan_keys: Vec<String> = Vec::new();
    let mut est_rows_u128 = l.stats.null_keys as u128;

    for (key, &l_count) in &l.counts {
        match r.counts.get(key) {
            Some(&r_count) => {
                matched_left_rows += l_count;
                matched_left_distinct_keys += 1;
                let prod = (l_count as u128).saturating_mul(r_count as u128);
                est_rows_u128 = est_rows_u128.saturating_add(prod);
            }
            None => {
                est_rows_u128 = est_rows_u128.saturating_add(l_count as u128);
                unmatched_left_distinct_keys += 1;
                if sample_orphan_keys.len() < SAMPLE_ORPHAN_LIMIT {
                    sample_orphan_keys.push(key.clone());
                } else if let Some(max_pos) = sample_orphan_keys
                    .iter()
                    .enumerate()
                    .max_by(|a, b| a.1.cmp(b.1))
                    .map(|(i, _)| i)
                {
                    if key < &sample_orphan_keys[max_pos] {
                        sample_orphan_keys[max_pos] = key.clone();
                    }
                }
            }
        }
    }

    sample_orphan_keys.sort();

    let matched_left_row_pct = if l.stats.non_null_keys > 0 {
        (matched_left_rows as f64 / l.stats.non_null_keys as f64) * 100.0
    } else {
        0.0
    };

    let fanout_i128 = est_rows_u128.min(i128::MAX as u128) as i128 - (l.stats.total_rows as i128);
    let estimated_left_join_rows = est_rows_u128.min(usize::MAX as u128) as usize;
    let fanout_rows = fanout_i128.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    let fanout_pct = if l.stats.total_rows > 0 {
        (fanout_i128 as f64 / l.stats.total_rows as f64) * 100.0
    } else {
        0.0
    };
    let has_fanout = r.stats.duplicate_distinct_keys > 0 && fanout_i128 > 0;

    let date_overlap = date_col.map(|col| {
        let overlap_days = l.dates.intersection(&r.dates).count();
        DateOverlap {
            column: col.to_string(),
            left_min: l.dates.iter().copied().min().map(format_epoch_days),
            left_max: l.dates.iter().copied().max().map(format_epoch_days),
            right_min: r.dates.iter().copied().min().map(format_epoch_days),
            right_max: r.dates.iter().copied().max().map(format_epoch_days),
            overlap_days,
            has_overlap: overlap_days > 0,
        }
    });

    let mut warnings = Vec::new();
    if dtype_mismatch {
        warnings.push(format!(
            "key dtype mismatch: {} (left) vs {} (right)",
            l.stats.dtype, r.stats.dtype
        ));
    }
    if l.stats.whitespace_keys > 0 {
        warnings.push(format!(
            "{} left keys have leading/trailing whitespace",
            l.stats.whitespace_keys
        ));
    }
    if r.stats.whitespace_keys > 0 {
        warnings.push(format!(
            "{} right keys have leading/trailing whitespace",
            r.stats.whitespace_keys
        ));
    }
    if has_fanout {
        warnings.push(format!(
            "{} duplicate keys in right (max multiplicity {}) — left join will expand rows by {:+} ({:+.1}%)",
            r.stats.duplicate_distinct_keys, r.stats.max_multiplicity, fanout_rows, fanout_pct
        ));
    }
    if unmatched_left_distinct_keys > 0 {
        warnings.push(format!(
            "{unmatched_left_distinct_keys} orphan distinct keys in left missing from right ({matched_left_row_pct:.1}% row match rate)"
        ));
    }
    if let Some(ref ov) = date_overlap {
        if !ov.has_overlap {
            warnings.push(format!("no overlapping dates on column {}", ov.column));
        }
    }

    Ok(JoinCheckReport {
        left_path: left.display().to_string(),
        right_path: right.display().to_string(),
        on: on.to_string(),
        dtype_mismatch,
        left: l.stats,
        right: r.stats,
        matched_left_rows,
        matched_left_row_pct,
        matched_left_distinct_keys,
        unmatched_left_distinct_keys,
        sample_orphan_keys,
        estimated_left_join_rows,
        fanout_rows,
        fanout_pct,
        has_fanout,
        date_overlap,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Date32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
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
    fn detects_fanout_orphans_whitespace_and_date_overlap() {
        let dir = std::env::temp_dir();
        let left_path = dir.join("dataslice_join_left.parquet");
        let right_path = dir.join("dataslice_join_right.parquet");

        let sl = Arc::new(Schema::new(vec![
            Field::new("cp", DataType::Utf8, true),
            Field::new("dt", DataType::Date32, false),
        ]));
        let bl = RecordBatch::try_new(
            sl.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("A"),
                    Some("A"),
                    Some("B"),
                    Some("ORPHAN"),
                    Some("A "),
                ])),
                Arc::new(Date32Array::from(vec![
                    20_089, 20_090, 20_090, 20_091, 20_091,
                ])),
            ],
        )
        .unwrap();
        write_pq(&left_path, sl, &bl);

        let sr = Arc::new(Schema::new(vec![
            Field::new("cp", DataType::Utf8, false),
            Field::new("dt", DataType::Date32, false),
        ]));
        let br = RecordBatch::try_new(
            sr.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A", "A", "B"])),
                Arc::new(Date32Array::from(vec![20_090, 20_091, 20_092])),
            ],
        )
        .unwrap();
        write_pq(&right_path, sr, &br);

        let report = check_join(&left_path, &right_path, "cp", Some("dt")).unwrap();
        assert!(!report.dtype_mismatch);
        assert_eq!(report.left.whitespace_keys, 1);
        assert_eq!(report.right.duplicate_distinct_keys, 1);
        assert_eq!(report.right.max_multiplicity, 2);
        assert_eq!(report.matched_left_rows, 3);
        assert_eq!(report.unmatched_left_distinct_keys, 2); // "A " and "ORPHAN"
                                                            // A (2*2=4) + B (1*1=1) + ORPHAN (1) + "A " (1) = 7
        assert_eq!(report.estimated_left_join_rows, 7);
        assert_eq!(report.fanout_rows, 2);
        assert!(report.has_fanout);

        let ov = report.date_overlap.unwrap();
        assert_eq!(ov.overlap_days, 2);
        assert!(ov.has_overlap);

        let _ = std::fs::remove_file(&left_path);
        let _ = std::fs::remove_file(&right_path);
    }
}
