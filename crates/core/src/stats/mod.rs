//! Statistical primitives: quantiles, t-digest, ES/CVaR, skewness, excess kurtosis, PSI, KS, and sentinel hints.

pub mod tdigest;

use serde::Serialize;

use tdigest::TDigest;

pub const DEFAULT_HISTOGRAM_BINS: usize = 12;

/// Common numeric sentinel values frequently used to encode missing data in legacy feeds.
pub const NUMERIC_SENTINELS: &[f64] = &[
    -999.0,
    -9999.0,
    -99999.0,
    9999.0,
    99999.0,
    999_999.0,
    9_999_999.0,
];

/// Counts of non-finite floating-point values encountered while scanning a column.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct NonFiniteCounts {
    pub nan: usize,
    pub pos_inf: usize,
    pub neg_inf: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct SentinelHit {
    pub value: f64,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct HistogramBin {
    pub lo: f64,
    pub hi: f64,
    pub count: usize,
}

/// One-pass online moments accumulator (Terriberry/Welford extension) for streaming mode.
#[derive(Debug, Clone)]
pub struct StreamingMoments {
    n: usize,
    mean: f64,
    m2: f64,
    m3: f64,
    m4: f64,
    min: f64,
    max: f64,
    pub zero_count: usize,
    pub negative_count: usize,
}

impl Default for StreamingMoments {
    fn default() -> Self {
        Self {
            n: 0,
            mean: 0.0,
            m2: 0.0,
            m3: 0.0,
            m4: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            zero_count: 0,
            negative_count: 0,
        }
    }
}

impl StreamingMoments {
    pub fn push(&mut self, x: f64) {
        if x < self.min {
            self.min = x;
        }
        if x > self.max {
            self.max = x;
        }
        if x == 0.0 {
            self.zero_count += 1;
        } else if x < 0.0 {
            self.negative_count += 1;
        }
        let n1 = self.n as f64;
        self.n += 1;
        let n = self.n as f64;
        let delta = x - self.mean;
        let delta_n = delta / n;
        let delta_n2 = delta_n * delta_n;
        let term1 = delta * delta_n * n1;
        self.mean += delta_n;
        self.m4 += term1 * delta_n2 * (n * n - 3.0 * n + 3.0) + 6.0 * delta_n2 * self.m2
            - 4.0 * delta_n * self.m3;
        self.m3 += term1 * delta_n * (n - 2.0) - 3.0 * delta_n * self.m2;
        self.m2 += term1;
    }

    pub fn count(&self) -> usize {
        self.n
    }

    pub fn mean(&self) -> Option<f64> {
        if self.n == 0 {
            None
        } else if self.min == self.max {
            Some(self.min)
        } else {
            self.mean.is_finite().then_some(self.mean)
        }
    }

    pub fn std(&self) -> Option<f64> {
        if self.n == 0 {
            None
        } else if self.n == 1 || self.min == self.max {
            Some(0.0)
        } else {
            let s = (self.m2 / (self.n as f64 - 1.0)).sqrt();
            s.is_finite().then_some(s)
        }
    }

    pub fn skewness(&self) -> Option<f64> {
        if self.n < 2 || self.min == self.max || self.m2 <= 0.0 {
            return None;
        }
        let nf = self.n as f64;
        let var_pop = self.m2 / nf;
        let sd_pop = var_pop.sqrt();
        let skew = (self.m3 / nf) / (sd_pop * sd_pop * sd_pop);
        skew.is_finite().then_some(skew)
    }

    pub fn excess_kurtosis(&self) -> Option<f64> {
        if self.n < 2 || self.min == self.max || self.m2 <= 0.0 {
            return None;
        }
        let nf = self.n as f64;
        let var_pop = self.m2 / nf;
        let kurt = (self.m4 / nf) / (var_pop * var_pop) - 3.0;
        kurt.is_finite().then_some(kurt)
    }
}

pub fn compute_histogram(sorted: &[f64], bins: usize) -> Vec<HistogramBin> {
    if sorted.is_empty() || bins == 0 {
        return Vec::new();
    }
    let lo = sorted[0];
    let hi = sorted[sorted.len() - 1];
    if lo == hi {
        return vec![HistogramBin {
            lo,
            hi,
            count: sorted.len(),
        }];
    }
    let width = hi / bins as f64 - lo / bins as f64;
    if !width.is_finite() || width <= 0.0 {
        return vec![HistogramBin {
            lo,
            hi,
            count: sorted.len(),
        }];
    }
    let mut counts = vec![0usize; bins];
    for &v in sorted {
        let idx_f = (v / width - lo / width).floor();
        let idx = if idx_f.is_nan() || idx_f < 0.0 {
            0usize
        } else {
            (idx_f as usize).min(bins - 1)
        };
        counts[idx] += 1;
    }
    counts
        .into_iter()
        .enumerate()
        .map(|(i, count)| HistogramBin {
            lo: lo + i as f64 * width,
            hi: if i + 1 == bins {
                hi
            } else {
                lo + (i + 1) as f64 * width
            },
            count,
        })
        .collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct NumericSummary {
    pub finite_count: usize,
    pub nan_count: usize,
    pub pos_inf_count: usize,
    pub neg_inf_count: usize,
    pub zero_count: usize,
    pub negative_count: usize,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub mean: Option<f64>,
    pub std: Option<f64>,
    pub p0_1: Option<f64>,
    pub p1: Option<f64>,
    pub p5: Option<f64>,
    pub p25: Option<f64>,
    pub p50: Option<f64>,
    pub p75: Option<f64>,
    pub p95: Option<f64>,
    pub p99: Option<f64>,
    pub p99_9: Option<f64>,
    /// Expected Shortfall (CVaR) of the lower 5% tail (mean of values <= p5).
    pub es_95_low: Option<f64>,
    /// Expected Shortfall (CVaR) of the lower 1% tail (mean of values <= p1).
    pub es_99_low: Option<f64>,
    /// Expected Shortfall (CVaR) of the upper 5% tail (mean of values >= p95).
    pub es_95_high: Option<f64>,
    /// Expected Shortfall (CVaR) of the upper 1% tail (mean of values >= p99).
    pub es_99_high: Option<f64>,
    /// Fisher-Pearson standardized skewness (population moment).
    pub skewness: Option<f64>,
    /// Excess kurtosis (fourth standardized moment minus 3).
    pub excess_kurtosis: Option<f64>,
    pub sentinels: Vec<SentinelHit>,
    pub histogram: Vec<HistogramBin>,
}

/// Linear-interpolation quantile on a **sorted, non-empty** slice of finite `f64` values.
/// Matches NumPy's default `"linear"` method.
pub fn quantile_sorted(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let p = p.clamp(0.0, 1.0);
    let max_idx = (sorted.len() - 1) as f64;
    let pos = p * max_idx;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        Some(sorted[lo])
    } else {
        let frac = pos - lo as f64;
        Some(sorted[lo] + frac * (sorted[hi] - sorted[lo]))
    }
}

/// Compute a full tail-aware numeric summary from finite values and non-finite counts.
///
/// Sorts `finite` in place.
pub fn summarize_numeric(finite: &mut [f64], non_finite: NonFiniteCounts) -> NumericSummary {
    let n = finite.len();
    if n == 0 {
        return NumericSummary {
            finite_count: 0,
            nan_count: non_finite.nan,
            pos_inf_count: non_finite.pos_inf,
            neg_inf_count: non_finite.neg_inf,
            zero_count: 0,
            negative_count: 0,
            min: None,
            max: None,
            mean: None,
            std: None,
            p0_1: None,
            p1: None,
            p5: None,
            p25: None,
            p50: None,
            p75: None,
            p95: None,
            p99: None,
            p99_9: None,
            es_95_low: None,
            es_99_low: None,
            es_95_high: None,
            es_99_high: None,
            skewness: None,
            excess_kurtosis: None,
            sentinels: Vec::new(),
            histogram: Vec::new(),
        };
    }

    finite.sort_unstable_by(f64::total_cmp);

    let mut sum = 0.0_f64;
    let mut zero_count = 0usize;
    let mut negative_count = 0usize;
    let mut sentinel_counts = [0usize; NUMERIC_SENTINELS.len()];

    for &v in finite.iter() {
        sum += v;
        if v == 0.0 {
            zero_count += 1;
        } else if v < 0.0 {
            negative_count += 1;
        }
        for (i, &s) in NUMERIC_SENTINELS.iter().enumerate() {
            if v == s {
                sentinel_counts[i] += 1;
            }
        }
    }

    let nf = n as f64;
    let is_constant = finite[0] == finite[n - 1];
    let mean = if is_constant {
        finite[0]
    } else {
        let m = sum / nf;
        if m.is_finite() {
            m
        } else {
            finite.iter().map(|&v| v / nf).sum()
        }
    };

    let (std, skewness, excess_kurtosis) = if is_constant {
        (Some(0.0), None, None)
    } else {
        let mut m2 = 0.0_f64;
        let mut m3 = 0.0_f64;
        let mut m4 = 0.0_f64;
        for &v in finite.iter() {
            let d = v - mean;
            let d2 = d * d;
            m2 += d2;
            m3 += d2 * d;
            m4 += d2 * d2;
        }

        let var_pop = m2 / nf;
        let std = if n >= 2 {
            let s = (m2 / (nf - 1.0)).sqrt();
            s.is_finite().then_some(s)
        } else {
            Some(0.0)
        };
        let (skewness, excess_kurtosis) = if var_pop > 0.0 && var_pop.is_finite() {
            let sd_pop = var_pop.sqrt();
            let skew = (m3 / nf) / (sd_pop * sd_pop * sd_pop);
            let kurt = (m4 / nf) / (var_pop * var_pop) - 3.0;
            (
                skew.is_finite().then_some(skew),
                kurt.is_finite().then_some(kurt),
            )
        } else {
            (None, None)
        };
        (std, skewness, excess_kurtosis)
    };

    let p0_1 = quantile_sorted(finite, 0.001);
    let p1 = quantile_sorted(finite, 0.01);
    let p5 = quantile_sorted(finite, 0.05);
    let p25 = quantile_sorted(finite, 0.25);
    let p50 = quantile_sorted(finite, 0.50);
    let p75 = quantile_sorted(finite, 0.75);
    let p95 = quantile_sorted(finite, 0.95);
    let p99 = quantile_sorted(finite, 0.99);
    let p99_9 = quantile_sorted(finite, 0.999);

    let es_95_low = p5.and_then(|t| tail_mean_le(finite, t));
    let es_99_low = p1.and_then(|t| tail_mean_le(finite, t));
    let es_95_high = p95.and_then(|t| tail_mean_ge(finite, t));
    let es_99_high = p99.and_then(|t| tail_mean_ge(finite, t));

    let sentinels = NUMERIC_SENTINELS
        .iter()
        .zip(sentinel_counts)
        .filter_map(|(&value, count)| {
            if count > 0 {
                Some(SentinelHit { value, count })
            } else {
                None
            }
        })
        .collect();

    NumericSummary {
        finite_count: n,
        nan_count: non_finite.nan,
        pos_inf_count: non_finite.pos_inf,
        neg_inf_count: non_finite.neg_inf,
        zero_count,
        negative_count,
        min: Some(finite[0]),
        max: Some(finite[n - 1]),
        mean: Some(mean),
        std,
        p0_1,
        p1,
        p5,
        p25,
        p50,
        p75,
        p95,
        p99,
        p99_9,
        es_95_low,
        es_99_low,
        es_95_high,
        es_99_high,
        skewness,
        excess_kurtosis,
        sentinels,
        histogram: compute_histogram(finite, DEFAULT_HISTOGRAM_BINS),
    }
}

/// Build an approximate `NumericSummary` in bounded memory from a `TDigest` and online moments.
pub fn summarize_numeric_streaming(
    mut digest: TDigest,
    moments: &StreamingMoments,
    non_finite: NonFiniteCounts,
    sentinel_counts: &[usize],
) -> NumericSummary {
    let n = moments.count();
    let p0_1 = digest.quantile(0.001);
    let p1 = digest.quantile(0.01);
    let p5 = digest.quantile(0.05);
    let p25 = digest.quantile(0.25);
    let p50 = digest.quantile(0.50);
    let p75 = digest.quantile(0.75);
    let p95 = digest.quantile(0.95);
    let p99 = digest.quantile(0.99);
    let p99_9 = digest.quantile(0.999);

    let es_95_low = p5.and_then(|t| digest.tail_mean_le(t));
    let es_99_low = p1.and_then(|t| digest.tail_mean_le(t));
    let es_95_high = p95.and_then(|t| digest.tail_mean_ge(t));
    let es_99_high = p99.and_then(|t| digest.tail_mean_ge(t));

    let sentinels = NUMERIC_SENTINELS
        .iter()
        .zip(sentinel_counts.iter().copied())
        .filter_map(|(&value, count)| (count > 0).then_some(SentinelHit { value, count }))
        .collect();

    let min = digest.min();
    let max = digest.max();
    let histogram = digest
        .into_histogram(DEFAULT_HISTOGRAM_BINS)
        .into_iter()
        .map(|(lo, hi, count)| HistogramBin { lo, hi, count })
        .collect();

    NumericSummary {
        finite_count: n,
        nan_count: non_finite.nan,
        pos_inf_count: non_finite.pos_inf,
        neg_inf_count: non_finite.neg_inf,
        zero_count: moments.zero_count,
        negative_count: moments.negative_count,
        min,
        max,
        mean: moments.mean(),
        std: moments.std(),
        p0_1,
        p1,
        p5,
        p25,
        p50,
        p75,
        p95,
        p99,
        p99_9,
        es_95_low,
        es_99_low,
        es_95_high,
        es_99_high,
        skewness: moments.skewness(),
        excess_kurtosis: moments.excess_kurtosis(),
        sentinels,
        histogram,
    }
}

fn tail_mean_le(sorted: &[f64], threshold: f64) -> Option<f64> {
    let end = sorted.partition_point(|&v| v <= threshold);
    if end == 0 {
        return None;
    }
    let sum: f64 = sorted[..end].iter().sum();
    Some(sum / end as f64)
}

fn tail_mean_ge(sorted: &[f64], threshold: f64) -> Option<f64> {
    let start = sorted.partition_point(|&v| v < threshold);
    if start >= sorted.len() {
        return None;
    }
    let slice = &sorted[start..];
    let sum: f64 = slice.iter().sum();
    Some(sum / slice.len() as f64)
}

/// Population Stability Index (PSI) between two **sorted, non-empty** slices of finite values.
///
/// Uses up to `num_bins` quantile-based bins derived from `baseline_sorted`.
/// Bin proportions are floored at `1e-6` so log-ratios remain finite.
pub fn compute_psi(
    baseline_sorted: &[f64],
    current_sorted: &[f64],
    num_bins: usize,
) -> Option<f64> {
    if baseline_sorted.is_empty() || current_sorted.is_empty() || num_bins < 2 {
        return None;
    }

    // Build strictly increasing interior cut points strictly below max(baseline) so
    // right-closed (-inf, e] bins never collapse a boundary point mass into a single bin.
    let base_min = baseline_sorted[0];
    let base_max = baseline_sorted[baseline_sorted.len() - 1];
    let mut edges = Vec::with_capacity(num_bins - 1);
    if base_min < base_max {
        for i in 1..num_bins {
            let p = i as f64 / num_bins as f64;
            if let Some(q) = quantile_sorted(baseline_sorted, p) {
                if q < base_max && edges.last().is_none_or(|&prev: &f64| q > prev) {
                    edges.push(q);
                }
            }
        }
        // If all interior quantiles equal base_max (e.g. heavily skewed binary 0/1 flag),
        // insert a single cut at the largest baseline value strictly below base_max.
        if edges.is_empty() {
            let idx = baseline_sorted.partition_point(|&v| v < base_max);
            if idx > 0 {
                edges.push(baseline_sorted[idx - 1]);
            }
        }
    }
    if edges.is_empty() {
        // Constant baseline; check whether current is also concentrated at that value.
        let base_val = baseline_sorted[0];
        let same_count = current_sorted.iter().filter(|&&v| v == base_val).count() as f64;
        let same_pct = (same_count / current_sorted.len() as f64).clamp(1e-6, 1.0);
        let diff_pct = (1.0 - same_pct).max(1e-6);
        let base_same = 1.0 - 1e-6;
        let base_diff = 1e-6;
        return Some(
            (same_pct - base_same) * (same_pct / base_same).ln()
                + (diff_pct - base_diff) * (diff_pct / base_diff).ln(),
        );
    }

    let n_bins = edges.len() + 1;
    let mut base_counts = vec![0usize; n_bins];
    let mut curr_counts = vec![0usize; n_bins];

    for &v in baseline_sorted {
        let bin = edges.partition_point(|&e| v > e);
        base_counts[bin] += 1;
    }
    for &v in current_sorted {
        let bin = edges.partition_point(|&e| v > e);
        curr_counts[bin] += 1;
    }

    let base_n = baseline_sorted.len() as f64;
    let curr_n = current_sorted.len() as f64;
    let eps = 1e-6_f64;

    let mut psi = 0.0_f64;
    for i in 0..n_bins {
        let p_base = (base_counts[i] as f64 / base_n).max(eps);
        let p_curr = (curr_counts[i] as f64 / curr_n).max(eps);
        psi += (p_curr - p_base) * (p_curr / p_base).ln();
    }
    Some(psi)
}

/// Approximate Population Stability Index (PSI) between two `TDigest` sketches.
///
/// Builds up to `num_bins` quantile-based bins from `baseline` and evaluates bin
/// proportions via each digest's CDF, keeping memory bounded regardless of row count.
pub fn compute_psi_tdigest(
    baseline: &mut TDigest,
    current: &mut TDigest,
    num_bins: usize,
) -> Option<f64> {
    baseline.compress();
    current.compress();
    if baseline.count() == 0 || current.count() == 0 || num_bins < 2 {
        return None;
    }

    let base_min = baseline.min()?;
    let base_max = baseline.max()?;
    let mut edges = Vec::with_capacity(num_bins - 1);
    if base_min < base_max {
        for i in 1..num_bins {
            let p = i as f64 / num_bins as f64;
            if let Some(q) = baseline.quantile(p) {
                if q < base_max && edges.last().is_none_or(|&prev: &f64| q > prev) {
                    edges.push(q);
                }
            }
        }
        if edges.is_empty() {
            if let Some(below) = baseline.largest_centroid_below(base_max) {
                edges.push(below);
            }
        }
    }

    let eps = 1e-6_f64;
    if edges.is_empty() {
        let same_pct = current.point_mass_fraction(base_min).clamp(eps, 1.0);
        let diff_pct = (1.0 - same_pct).max(eps);
        let base_same = 1.0 - eps;
        let base_diff = eps;
        return Some(
            (same_pct - base_same) * (same_pct / base_same).ln()
                + (diff_pct - base_diff) * (diff_pct / base_diff).ln(),
        );
    }

    let mut psi = 0.0_f64;
    let mut prev_b = 0.0_f64;
    let mut prev_c = 0.0_f64;
    for &e in &edges {
        let cb = baseline.cdf(e);
        let cc = current.cdf(e);
        let pb = (cb - prev_b).max(eps);
        let pc = (cc - prev_c).max(eps);
        psi += (pc - pb) * (pc / pb).ln();
        prev_b = cb.max(prev_b);
        prev_c = cc.max(prev_c);
    }
    let pb = (1.0 - prev_b).max(eps);
    let pc = (1.0 - prev_c).max(eps);
    psi += (pc - pb) * (pc / pb).ln();
    Some(psi)
}

/// Approximate two-sample Kolmogorov-Smirnov statistic `sup |F_a(x) - F_b(x)|`
/// evaluated over the merged centroid means (plus min/max endpoints) of two `TDigest`s.
pub fn compute_ks_tdigest(a: &mut TDigest, b: &mut TDigest) -> Option<f64> {
    a.compress();
    b.compress();
    if a.count() == 0 || b.count() == 0 {
        return None;
    }

    let mut raw = a.centroid_means();
    raw.extend(b.centroid_means());
    if let Some(v) = a.min() {
        raw.push(v);
    }
    if let Some(v) = a.max() {
        raw.push(v);
    }
    if let Some(v) = b.min() {
        raw.push(v);
    }
    if let Some(v) = b.max() {
        raw.push(v);
    }
    // Include left-hand limits (`x.next_down()`) so jump discontinuities at point
    // masses are evaluated on both sides (exact supremum of the piecewise-linear diff).
    let mut grid = Vec::with_capacity(raw.len() * 2);
    for x in raw {
        let prev = x.next_down();
        if prev.is_finite() {
            grid.push(prev);
        }
        grid.push(x);
    }
    grid.sort_unstable_by(f64::total_cmp);
    grid.dedup();

    let mut max_diff = 0.0_f64;
    for x in grid {
        let diff = (a.cdf(x) - b.cdf(x)).abs();
        if diff > max_diff {
            max_diff = diff;
        }
    }
    Some(max_diff)
}

/// Exact two-sample Kolmogorov-Smirnov statistic `sup |F_a(x) - F_b(x)|`
/// on two **sorted, non-empty** slices of finite values.
pub fn compute_ks(sorted_a: &[f64], sorted_b: &[f64]) -> Option<f64> {
    if sorted_a.is_empty() || sorted_b.is_empty() {
        return None;
    }
    let na = sorted_a.len() as f64;
    let nb = sorted_b.len() as f64;
    let (mut i, mut j) = (0usize, 0usize);
    let mut max_diff = 0.0_f64;

    while i < sorted_a.len() && j < sorted_b.len() {
        let va = sorted_a[i];
        let vb = sorted_b[j];
        let next = va.min(vb);
        while i < sorted_a.len() && sorted_a[i] <= next {
            i += 1;
        }
        while j < sorted_b.len() && sorted_b[j] <= next {
            j += 1;
        }
        let diff = ((i as f64 / na) - (j as f64 / nb)).abs();
        if diff > max_diff {
            max_diff = diff;
        }
    }
    Some(max_diff)
}

/// Detect likely unit/scale shifts (e.g. decimal <-> bps x100) by comparing medians
/// when the median is well separated from zero relative to IQR, falling back to the
/// IQR ratio for zero-centered distributions.
///
/// Returns `Some(ratio)` when `ratio >= 5.0` or `ratio <= 0.2`.
pub fn detect_scale_shift(base: &NumericSummary, curr: &NumericSummary) -> Option<f64> {
    let base_iqr = match (base.p25, base.p75) {
        (Some(lo), Some(hi)) => (hi - lo).abs(),
        _ => 0.0,
    };
    let curr_iqr = match (curr.p25, curr.p75) {
        (Some(lo), Some(hi)) => (hi - lo).abs(),
        _ => 0.0,
    };

    let ratio = match (base.p50, curr.p50) {
        (Some(b), Some(c))
            if b.abs() > 1e-12
                && c.abs() > 1e-12
                && b.abs() > 0.25 * base_iqr
                && c.abs() > 0.25 * curr_iqr =>
        {
            Some(c.abs() / b.abs())
        }
        _ if base_iqr > 1e-12 && curr_iqr > 1e-12 => Some(curr_iqr / base_iqr),
        _ => None,
    }?;

    if (5.0..=f64::MAX).contains(&ratio) || (ratio > 0.0 && ratio <= 0.2) {
        Some(ratio)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_quantiles_with_linear_interpolation() {
        let data = vec![10.0, 20.0, 30.0, 40.0];
        assert_eq!(quantile_sorted(&data, 0.0), Some(10.0));
        assert_eq!(quantile_sorted(&data, 0.5), Some(25.0));
        assert_eq!(quantile_sorted(&data, 0.25), Some(17.5));
        assert_eq!(quantile_sorted(&data, 1.0), Some(40.0));
    }

    #[test]
    fn summarizes_tails_moments_and_sentinels() {
        let mut values = vec![-999.0, 1.0, 2.0, 3.0, 4.0, 5.0, 0.0, -999.0];
        let summary = summarize_numeric(
            &mut values,
            NonFiniteCounts {
                nan: 2,
                pos_inf: 1,
                neg_inf: 0,
            },
        );
        assert_eq!(summary.finite_count, 8);
        assert_eq!(summary.nan_count, 2);
        assert_eq!(summary.pos_inf_count, 1);
        assert_eq!(summary.zero_count, 1);
        assert_eq!(summary.negative_count, 2);
        assert_eq!(summary.min, Some(-999.0));
        assert_eq!(summary.max, Some(5.0));
        assert_eq!(
            summary.sentinels,
            vec![SentinelHit {
                value: -999.0,
                count: 2
            }]
        );
        assert!(summary.es_95_low.unwrap() <= summary.p5.unwrap());
        assert!(summary.es_99_high.unwrap() >= summary.p99.unwrap());
    }

    #[test]
    fn symmetric_distribution_has_zero_skewness() {
        let mut values = vec![-2.0, -1.0, 0.0, 1.0, 2.0];
        let summary = summarize_numeric(&mut values, NonFiniteCounts::default());
        assert!(summary.skewness.unwrap().abs() < 1e-12);
        // Discrete uniform on 5 points has excess kurtosis -1.3
        assert!((summary.excess_kurtosis.unwrap() - (-1.3)).abs() < 1e-9);
    }

    #[test]
    fn handles_empty_finite_slice() {
        let mut values = Vec::new();
        let summary = summarize_numeric(
            &mut values,
            NonFiniteCounts {
                nan: 3,
                pos_inf: 0,
                neg_inf: 0,
            },
        );
        assert_eq!(summary.finite_count, 0);
        assert_eq!(summary.nan_count, 3);
        assert!(summary.mean.is_none());
        assert!(summary.p50.is_none());
    }

    #[test]
    fn psi_and_ks_detect_identical_vs_shifted_distributions() {
        let a: Vec<f64> = (0..1000).map(|i| i as f64).collect();
        let b: Vec<f64> = (0..1000).map(|i| i as f64).collect();
        let c: Vec<f64> = (0..1000).map(|i| (i as f64) * 100.0).collect();

        assert!(compute_psi(&a, &b, 10).unwrap().abs() < 1e-9);
        assert!(compute_ks(&a, &b).unwrap().abs() < 1e-12);

        assert!(compute_psi(&a, &c, 10).unwrap() > 1.0);
        assert!(compute_ks(&a, &c).unwrap() > 0.9);
    }

    #[test]
    fn detects_hundred_x_scale_shift() {
        let mut base_vals: Vec<f64> = (1..=100).map(|i| i as f64 * 0.001).collect();
        let mut curr_vals: Vec<f64> = (1..=100).map(|i| i as f64 * 0.1).collect();
        let base = summarize_numeric(&mut base_vals, NonFiniteCounts::default());
        let curr = summarize_numeric(&mut curr_vals, NonFiniteCounts::default());
        let ratio = detect_scale_shift(&base, &curr).unwrap();
        assert!((ratio - 100.0).abs() < 1e-6);
    }

    #[test]
    fn psi_detects_binary_boundary_point_mass_shift() {
        let mut base = vec![0.0; 50];
        base.extend(vec![1.0; 950]);
        let mut curr = vec![0.0; 990];
        curr.extend(vec![1.0; 10]);
        let psi = compute_psi(&base, &curr, 10).unwrap();
        assert!(psi > 1.0, "expected large PSI for binary flip, got {psi}");
    }

    #[test]
    fn constant_point_one_has_no_bogus_skew_or_kurtosis() {
        let mut vals = vec![0.1_f64; 10];
        let s = summarize_numeric(&mut vals, NonFiniteCounts::default());
        assert_eq!(s.std, Some(0.0));
        assert!(s.skewness.is_none());
        assert!(s.excess_kurtosis.is_none());

        let mut sm = StreamingMoments::default();
        for _ in 0..10 {
            sm.push(0.1_f64);
        }
        assert_eq!(sm.std(), Some(0.0));
        assert!(sm.skewness().is_none());
        assert!(sm.excess_kurtosis().is_none());
    }

    #[test]
    fn streaming_psi_and_ks_match_exact_on_shifted_and_binary_distributions() {
        let a: Vec<f64> = (0..2_000).map(|i| i as f64).collect();
        let b: Vec<f64> = (0..2_000).map(|i| i as f64).collect();
        let c: Vec<f64> = (0..2_000).map(|i| (i as f64) * 100.0).collect();

        let make = |vals: &[f64]| {
            let mut td = TDigest::new(150.0);
            for &v in vals {
                td.add(v);
            }
            td
        };
        let mut ta = make(&a);
        let mut tb = make(&b);
        let mut tc = make(&c);

        assert!(compute_psi_tdigest(&mut ta, &mut tb, 10).unwrap().abs() < 0.01);
        assert!(compute_ks_tdigest(&mut ta, &mut tb).unwrap().abs() < 0.01);
        assert!(compute_psi_tdigest(&mut ta, &mut tc, 10).unwrap() > 1.0);
        assert!(compute_ks_tdigest(&mut ta, &mut tc).unwrap() > 0.9);

        // Binary flip: both PSI and KS must flag large shift.
        let mut base_bin = TDigest::new(150.0);
        let mut curr_bin = TDigest::new(150.0);
        for _ in 0..50 {
            base_bin.add(0.0);
        }
        for _ in 0..950 {
            base_bin.add(1.0);
        }
        for _ in 0..990 {
            curr_bin.add(0.0);
        }
        for _ in 0..10 {
            curr_bin.add(1.0);
        }
        let psi = compute_psi_tdigest(&mut base_bin, &mut curr_bin, 10).unwrap();
        let ks = compute_ks_tdigest(&mut base_bin, &mut curr_bin).unwrap();
        assert!(
            psi > 1.0,
            "expected large streaming PSI for binary flip, got {psi}"
        );
        assert!(
            (ks - 0.94).abs() < 1e-6,
            "expected KS ≈ 0.94 for binary flip, got {ks}"
        );

        // Constant baseline vs identical constant and shifted constant.
        let mut c_base = make(&vec![5.0; 1_000]);
        let mut c_same = make(&vec![5.0; 1_000]);
        let mut c_diff = make(&vec![6.0; 1_000]);
        assert!(
            compute_psi_tdigest(&mut c_base, &mut c_same, 10)
                .unwrap()
                .abs()
                < 1e-5
        );
        assert!(compute_psi_tdigest(&mut c_base, &mut c_diff, 10).unwrap() > 10.0);

        // Outlier-perturbed binary: 1 row out of 1,000 changed from 2.0 -> 1.0 must NOT spike PSI or KS!
        let mut ob_l = make(&[vec![0.0; 500], vec![1.0; 499], vec![2.0; 1]].concat());
        let mut ob_r = make(&[vec![0.0; 500], vec![1.0; 500]].concat());
        let ob_psi = compute_psi_tdigest(&mut ob_l, &mut ob_r, 10).unwrap();
        let ob_ks = compute_ks_tdigest(&mut ob_l, &mut ob_r).unwrap();
        assert!(
            ob_psi < 0.01,
            "1-row outlier perturbation must not spike PSI, got {ob_psi}"
        );
        assert!(
            (ob_ks - 0.001).abs() < 1e-6,
            "1-row outlier perturbation must yield KS ≈ 0.001, got {ob_ks}"
        );

        // Ternary vs binary (45% mass shifted from 0.5 -> 1.0): KS == 0.45, PSI > 1.0.
        let mut tern = make(&[vec![0.0; 50], vec![0.5; 450], vec![1.0; 500]].concat());
        let mut bin2 = make(&[vec![0.0; 50], vec![1.0; 950]].concat());
        let t_ks = compute_ks_tdigest(&mut tern, &mut bin2).unwrap();
        let t_psi = compute_psi_tdigest(&mut tern, &mut bin2, 10).unwrap();
        assert!(
            (t_ks - 0.45).abs() < 1e-6,
            "expected KS ≈ 0.45 for ternary vs binary, got {t_ks}"
        );
        assert!(
            t_psi > 1.0,
            "expected PSI > 1.0 for ternary vs binary, got {t_psi}"
        );

        // Left-hand limit check: Uniform[0, 100] vs Constant(51.0) -> sup at 51.0^- ≈ 0.51.
        let mut unif = make(&(0..=1_000).map(|i| i as f64 / 10.0).collect::<Vec<_>>());
        let mut pt = make(&vec![51.0; 1_000]);
        let pt_ks = compute_ks_tdigest(&mut unif, &mut pt).unwrap();
        assert!(
            pt_ks >= 0.50,
            "expected left-hand-limit KS >= 0.50, got {pt_ks}"
        );
    }

    #[test]
    fn scale_shift_ignores_zero_centered_median_noise() {
        let mut a: Vec<f64> = (-500..=500).map(|i| i as f64 + 1.2).collect();
        let mut b: Vec<f64> = (-500..=500).map(|i| i as f64 + 7.5).collect();
        let sa = summarize_numeric(&mut a, NonFiniteCounts::default());
        let sb = summarize_numeric(&mut b, NonFiniteCounts::default());
        assert!(detect_scale_shift(&sa, &sb).is_none());
    }
}
