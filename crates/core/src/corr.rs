use std::path::Path;

use arrow::array::{
    Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::DataType;
use rayon::prelude::*;
use serde::Serialize;

use crate::io::{open_batches, open_batches_projected};
use crate::Result;

const DEFAULT_TOP_PAIRS: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CorrMethod {
    Pearson,
    Spearman,
}

impl CorrMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pearson => "pearson",
            Self::Spearman => "spearman",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CorrPair {
    pub col_a: String,
    pub col_b: String,
    pub r: f64,
    pub n: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct CorrReport {
    pub path: String,
    pub method: CorrMethod,
    pub rows: usize,
    pub columns: Vec<String>,
    /// Symmetric correlation matrix (`matrix[i][j]`).
    pub matrix: Vec<Vec<Option<f64>>>,
    /// Strongest correlated off-diagonal pairs sorted by `|r|` descending.
    pub top_pairs: Vec<CorrPair>,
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

fn extract_finite_or_nan(array: &dyn Array, row: usize) -> f64 {
    if array.is_null(row) {
        return f64::NAN;
    }
    let v = match array.data_type() {
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .map_or(f64::NAN, |a| a.value(row)),
        DataType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map_or(f64::NAN, |a| a.value(row) as f64),
        _ => f64::NAN,
    };
    if v.is_finite() {
        v
    } else {
        f64::NAN
    }
}

/// Online pairwise Welford accumulator for zero-row-storage Pearson correlation.
#[derive(Debug, Clone)]
struct PairWelford {
    n: usize,
    mean_x: f64,
    mean_y: f64,
    m2_x: f64,
    m2_y: f64,
    cov: f64,
    min_x: f64,
    max_x: f64,
    min_y: f64,
    max_y: f64,
}

impl Default for PairWelford {
    fn default() -> Self {
        Self {
            n: 0,
            mean_x: 0.0,
            mean_y: 0.0,
            m2_x: 0.0,
            m2_y: 0.0,
            cov: 0.0,
            min_x: f64::INFINITY,
            max_x: f64::NEG_INFINITY,
            min_y: f64::INFINITY,
            max_y: f64::NEG_INFINITY,
        }
    }
}

impl PairWelford {
    #[inline]
    fn push(&mut self, x: f64, y: f64) {
        if x < self.min_x {
            self.min_x = x;
        }
        if x > self.max_x {
            self.max_x = x;
        }
        if y < self.min_y {
            self.min_y = y;
        }
        if y > self.max_y {
            self.max_y = y;
        }
        self.n += 1;
        let nf = self.n as f64;
        let dx = x - self.mean_x;
        self.mean_x += dx / nf;
        let dx2 = x - self.mean_x;
        let dy = y - self.mean_y;
        self.mean_y += dy / nf;
        let dy2 = y - self.mean_y;
        self.m2_x += dx * dx2;
        self.m2_y += dy * dy2;
        self.cov += dx * dy2;
    }

    fn finalize(&self) -> (Option<f64>, usize) {
        if self.n < 2
            || self.min_x == self.max_x
            || self.min_y == self.max_y
            || self.m2_x <= 0.0
            || self.m2_y <= 0.0
        {
            return (None, self.n);
        }
        let r = (self.cov / (self.m2_x.sqrt() * self.m2_y.sqrt())).clamp(-1.0, 1.0);
        (r.is_finite().then_some(r), self.n)
    }
}

fn pearson_dense(xs: &[f64], ys: &[f64]) -> Option<f64> {
    let mut acc = PairWelford::default();
    for (&x, &y) in xs.iter().zip(ys.iter()) {
        acc.push(x, y);
    }
    acc.finalize().0
}

/// Assign average fractional ranks for ties (1-based).
fn average_ranks(vals: &[f64]) -> Vec<f64> {
    let n = vals.len();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_unstable_by(|&a, &b| vals[a].total_cmp(&vals[b]));

    let mut ranks = vec![0.0_f64; n];
    let mut i = 0usize;
    while i < n {
        let mut j = i + 1;
        while j < n && vals[order[j]] == vals[order[i]] {
            j += 1;
        }
        let avg_rank = (i + j + 1) as f64 / 2.0;
        for &idx in &order[i..j] {
            ranks[idx] = avg_rank;
        }
        i = j;
    }
    ranks
}

fn spearman_pair(
    xs: &[f64],
    ys: &[f64],
    rx_full: Option<&[f64]>,
    ry_full: Option<&[f64]>,
) -> (Option<f64>, usize) {
    // Fast path: when both columns have zero missing values, reuse pre-computed ranks!
    if let (Some(rx), Some(ry)) = (rx_full, ry_full) {
        return (pearson_dense(rx, ry), rx.len());
    }
    let mut x_pair = Vec::new();
    let mut y_pair = Vec::new();
    for (&x, &y) in xs.iter().zip(ys.iter()) {
        if !x.is_nan() && !y.is_nan() {
            x_pair.push(x);
            y_pair.push(y);
        }
    }
    let n = x_pair.len();
    if n < 2 {
        return (None, n);
    }
    let rx = average_ranks(&x_pair);
    let ry = average_ranks(&y_pair);
    (pearson_dense(&rx, &ry), n)
}

pub fn correlate_file(path: &Path, top: Option<usize>) -> Result<CorrReport> {
    correlate_file_with_method(path, top, CorrMethod::Pearson)
}

pub fn correlate_file_with_method(
    path: &Path,
    top: Option<usize>,
    method: CorrMethod,
) -> Result<CorrReport> {
    let schema = open_batches(path)?.schema;

    let num_names: Vec<String> = schema
        .fields()
        .iter()
        .filter(|f| is_numeric(f.data_type()))
        .map(|f| f.name().clone())
        .collect();
    let num_name_refs: Vec<&str> = num_names.iter().map(String::as_str).collect();

    if num_names.is_empty() {
        let mut rows = 0usize;
        for batch_res in open_batches_projected(path, &[])? {
            rows += batch_res?.num_rows();
        }
        return Ok(CorrReport {
            path: path.display().to_string(),
            method,
            rows,
            columns: Vec::new(),
            matrix: Vec::new(),
            top_pairs: Vec::new(),
        });
    }

    let stream = open_batches_projected(path, &num_name_refs)?;
    let projected_schema = stream.schema.clone();
    let num_cols: Vec<(String, usize)> = num_names
        .iter()
        .filter_map(|name| {
            projected_schema
                .index_of(name)
                .ok()
                .map(|i| (name.clone(), i))
        })
        .collect();

    let k = num_cols.len();
    let columns: Vec<String> = num_cols.iter().map(|(name, _)| name.clone()).collect();
    let mut rows = 0usize;
    let mut matrix = vec![vec![None; k]; k];
    let mut pairs = Vec::new();

    match method {
        CorrMethod::Pearson => {
            // Streaming O(K^2) memory: never buffers full column vectors!
            let pair_count = k * (k + 1) / 2;
            let mut accs = vec![PairWelford::default(); pair_count];
            let mut col_counts = vec![0usize; k];
            let mut batch_vals: Vec<f64> = Vec::new();

            let tri_idx = |i: usize, j: usize| -> usize { i * (2 * k - i + 1) / 2 + (j - i) };

            for batch_res in stream {
                let batch = batch_res?;
                let n = batch.num_rows();
                rows += n;
                batch_vals.resize(k * n, f64::NAN);

                for (ci, (_, schema_idx)) in num_cols.iter().enumerate() {
                    let col = batch.column(*schema_idx);
                    let slice = &mut batch_vals[ci * n..(ci + 1) * n];
                    for (r, slot) in slice.iter_mut().enumerate() {
                        let v = extract_finite_or_nan(col.as_ref(), r);
                        if !v.is_nan() {
                            col_counts[ci] += 1;
                        }
                        *slot = v;
                    }
                }

                for r in 0..n {
                    for i in 0..k {
                        let x = batch_vals[i * n + r];
                        if x.is_nan() {
                            continue;
                        }
                        for j in (i + 1)..k {
                            let y = batch_vals[j * n + r];
                            if !y.is_nan() {
                                let idx = tri_idx(i, j);
                                accs[idx].push(x, y);
                            }
                        }
                    }
                }
            }

            for i in 0..k {
                matrix[i][i] = (col_counts[i] > 0).then_some(1.0);
                for j in (i + 1)..k {
                    let (r, n) = accs[tri_idx(i, j)].finalize();
                    matrix[i][j] = r;
                    matrix[j][i] = r;
                    if let Some(rv) = r {
                        pairs.push(CorrPair {
                            col_a: columns[i].clone(),
                            col_b: columns[j].clone(),
                            r: rv,
                            n,
                        });
                    }
                }
            }
        }
        CorrMethod::Spearman => {
            // Compact f64 storage (NaN sentinel = half the RAM of Option<f64>).
            let mut data: Vec<Vec<f64>> = vec![Vec::new(); k];
            let mut has_missing = vec![false; k];

            for batch_res in stream {
                let batch = batch_res?;
                let n = batch.num_rows();
                rows += n;
                for (ci, (_, schema_idx)) in num_cols.iter().enumerate() {
                    let col = batch.column(*schema_idx);
                    let buf = &mut data[ci];
                    buf.reserve(n);
                    for row in 0..n {
                        let v = extract_finite_or_nan(col.as_ref(), row);
                        if v.is_nan() {
                            has_missing[ci] = true;
                        }
                        buf.push(v);
                    }
                }
            }

            // Pre-rank complete columns once in parallel: O(K N log N) instead of O(K^2 N log N).
            let full_ranks: Vec<Option<Vec<f64>>> = (0..k)
                .into_par_iter()
                .map(|i| (!has_missing[i] && !data[i].is_empty()).then(|| average_ranks(&data[i])))
                .collect();

            let upper_rows: Vec<Vec<(Option<f64>, usize)>> = (0..k)
                .into_par_iter()
                .map(|i| {
                    let mut row = Vec::with_capacity(k - i);
                    let finite_count = data[i].iter().filter(|v| !v.is_nan()).count();
                    row.push(((finite_count > 0).then_some(1.0), finite_count));
                    for j in (i + 1)..k {
                        row.push(spearman_pair(
                            &data[i],
                            &data[j],
                            full_ranks[i].as_deref(),
                            full_ranks[j].as_deref(),
                        ));
                    }
                    row
                })
                .collect();

            for i in 0..k {
                for (offset, &(r, n)) in upper_rows[i].iter().enumerate() {
                    let j = i + offset;
                    matrix[i][j] = r;
                    matrix[j][i] = r;
                    if i != j {
                        if let Some(rv) = r {
                            pairs.push(CorrPair {
                                col_a: columns[i].clone(),
                                col_b: columns[j].clone(),
                                r: rv,
                                n,
                            });
                        }
                    }
                }
            }
        }
    }

    pairs.sort_by(|a, b| b.r.abs().total_cmp(&a.r.abs()));
    pairs.truncate(top.unwrap_or(DEFAULT_TOP_PAIRS));

    Ok(CorrReport {
        path: path.display().to_string(),
        method,
        rows,
        columns,
        matrix,
        top_pairs: pairs,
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

    #[test]
    fn computes_pearson_and_spearman_matrices() {
        let path = std::env::temp_dir().join("dataslice_test_corr.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Float64, true),
            Field::new("exp_x", DataType::Float64, true),
            Field::new("neg_x", DataType::Float64, true),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    Some(2.0),
                    Some(3.0),
                    Some(4.0),
                    Some(5.0),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1.0_f64.exp()),
                    Some(2.0_f64.exp()),
                    Some(3.0_f64.exp()),
                    Some(4.0_f64.exp()),
                    Some(5.0_f64.exp()),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(-1.0),
                    Some(-2.0),
                    Some(-3.0),
                    Some(-4.0),
                    Some(-5.0),
                ])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "a", "b", "c", "d", "e",
                ])),
            ],
        )
        .unwrap();

        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let pearson_report =
            correlate_file_with_method(&path, Some(2), CorrMethod::Pearson).unwrap();
        assert_eq!(pearson_report.columns, vec!["x", "exp_x", "neg_x"]);
        assert!((pearson_report.matrix[0][2].unwrap() - (-1.0)).abs() < 1e-12);
        // exp(x) is nonlinear, so Pearson < 1.0
        assert!(pearson_report.matrix[0][1].unwrap() < 0.99);

        let spearman_report =
            correlate_file_with_method(&path, Some(2), CorrMethod::Spearman).unwrap();
        assert_eq!(spearman_report.method, CorrMethod::Spearman);
        // exp(x) is strictly monotonic, so Spearman == 1.0
        assert!((spearman_report.matrix[0][1].unwrap() - 1.0).abs() < 1e-12);
        assert!((spearman_report.matrix[0][2].unwrap() - (-1.0)).abs() < 1e-12);
        assert_eq!(spearman_report.top_pairs.len(), 2);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn constant_point_one_has_none_correlation() {
        let xs = vec![0.1_f64; 10];
        let ys: Vec<f64> = (0..10).map(|i| i as f64).collect();
        let mut acc = PairWelford::default();
        for (&x, &y) in xs.iter().zip(ys.iter()) {
            acc.push(x, y);
        }
        assert_eq!(acc.finalize().0, None);
        assert_eq!(spearman_pair(&xs, &ys, None, None).0, None);
    }

    #[test]
    fn average_ranks_handles_ties() {
        let ranks = average_ranks(&[10.0, 20.0, 20.0, 30.0]);
        assert_eq!(ranks, vec![1.0, 2.5, 2.5, 4.0]);
    }
}
