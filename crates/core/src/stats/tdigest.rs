//! Minimal merging T-Digest (Dunning & Ertl) for bounded-memory streaming quantiles.

use std::f64::consts::PI;

#[derive(Debug, Clone, Copy)]
struct Centroid {
    mean: f64,
    weight: f64,
    /// True when every observation merged into this centroid had the exact same value.
    atomic: bool,
}

impl Centroid {
    #[inline]
    fn left_weight(&self, min: f64) -> f64 {
        if self.atomic || self.mean <= min {
            0.0
        } else {
            self.weight / 2.0
        }
    }

    #[inline]
    fn right_weight(&self, max: f64) -> f64 {
        if self.atomic || self.mean >= max {
            0.0
        } else {
            self.weight / 2.0
        }
    }

    #[inline]
    fn point_weight(&self, min: f64, max: f64) -> f64 {
        self.weight - self.left_weight(min) - self.right_weight(max)
    }
}

#[derive(Debug, Clone)]
pub struct TDigest {
    compression: f64,
    centroids: Vec<Centroid>,
    buffer: Vec<f64>,
    max_buffer: usize,
    total_weight: f64,
    min: f64,
    max: f64,
    reverse: bool,
}

impl TDigest {
    pub fn new(compression: f64) -> Self {
        let compression = compression.max(10.0);
        let max_buffer = (compression * 5.0).ceil() as usize;
        Self {
            compression,
            centroids: Vec::new(),
            buffer: Vec::with_capacity(max_buffer),
            max_buffer,
            total_weight: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            reverse: false,
        }
    }

    pub fn add(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        // Normalize -0.0 to +0.0 so min/max ordering matches `total_cmp`.
        let value = if value == 0.0 { 0.0 } else { value };
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        self.buffer.push(value);
        if self.buffer.len() >= self.max_buffer {
            self.compress();
        }
    }

    pub fn count(&self) -> usize {
        self.total_weight as usize + self.buffer.len()
    }

    pub fn min(&self) -> Option<f64> {
        if self.count() == 0 {
            None
        } else {
            Some(self.min)
        }
    }

    pub fn max(&self) -> Option<f64> {
        if self.count() == 0 {
            None
        } else {
            Some(self.max)
        }
    }

    pub fn compress(&mut self) {
        if self.buffer.is_empty() {
            return;
        }

        let mut merged = Vec::with_capacity(self.centroids.len() + self.buffer.len());
        merged.append(&mut self.centroids);
        for v in self.buffer.drain(..) {
            merged.push(Centroid {
                mean: v,
                weight: 1.0,
                atomic: true,
            });
            self.total_weight += 1.0;
        }

        merged.sort_unstable_by(|a, b| a.mean.total_cmp(&b.mean));

        // Pre-coalesce equal-mean runs before the k1 merge loop so heavy point masses
        // are not eroded one unit observation at a time by an adjacent centroid.
        let mut write = 0usize;
        for read in 1..merged.len() {
            if merged[read].mean == merged[write].mean {
                merged[write].weight += merged[read].weight;
                merged[write].atomic &= merged[read].atomic;
            } else {
                write += 1;
                merged[write] = merged[read];
            }
        }
        merged.truncate(write + 1);

        let n = self.total_weight;
        if n <= 0.0 || merged.is_empty() {
            return;
        }

        // Alternate merge direction on each compress pass to prevent bias on sorted streams.
        let reverse = self.reverse;
        self.reverse = !self.reverse;
        if reverse {
            merged.reverse();
        }

        let mut out: Vec<Centroid> = Vec::with_capacity((self.compression as usize) + 2);
        let mut cur = merged[0];
        let mut weight_so_far = 0.0_f64;

        for c in merged.into_iter().skip(1) {
            let proposed = cur.weight + c.weight;
            // Always coalesce identical means losslessly before applying the k1 scale limit.
            if c.mean == cur.mean {
                cur.weight = proposed;
                cur.atomic &= c.atomic;
                continue;
            }
            let q0 = weight_so_far / n;
            let q1 = (weight_so_far + proposed) / n;
            // k_1 scale function: delta_k <= 1
            let dk = self.k1(q1) - self.k1(q0);
            if dk <= 1.0 {
                cur.mean += (c.mean - cur.mean) * (c.weight / proposed);
                cur.weight = proposed;
                cur.atomic = false;
            } else {
                weight_so_far += cur.weight;
                out.push(cur);
                cur = c;
            }
        }
        out.push(cur);
        if reverse {
            out.reverse();
        }
        self.centroids = out;
    }

    #[inline]
    fn k1(&self, q: f64) -> f64 {
        let q = q.clamp(0.0, 1.0);
        (self.compression / (2.0 * PI)) * (2.0 * q - 1.0).asin()
    }

    pub fn quantile(&mut self, q: f64) -> Option<f64> {
        self.compress();
        if self.centroids.is_empty() || self.total_weight <= 0.0 {
            return None;
        }
        let q = q.clamp(0.0, 1.0);
        if self.centroids.len() == 1 {
            return Some(self.centroids[0].mean);
        }
        if q == 0.0 {
            return Some(self.min);
        }
        if q == 1.0 {
            return Some(self.max);
        }

        let index = q * self.total_weight;
        let first = &self.centroids[0];
        let l0 = first.left_weight(self.min);
        if index < l0 {
            let frac = if l0 > 0.0 { index / l0 } else { 0.0 };
            return Some(self.min + frac * (first.mean - self.min));
        }

        let mut cum = l0;
        for i in 0..self.centroids.len() {
            let cur = &self.centroids[i];
            let p_cur = cur.point_weight(self.min, self.max);
            cum += p_cur;
            if index <= cum {
                return Some(cur.mean);
            }
            if i + 1 < self.centroids.len() {
                let next = &self.centroids[i + 1];
                let delta = cur.right_weight(self.max) + next.left_weight(self.min);
                if index < cum + delta && delta > 0.0 {
                    let frac = (index - cum) / delta;
                    return Some(cur.mean + frac * (next.mean - cur.mean));
                }
                cum += delta;
            }
        }

        let last = self.centroids.last()?;
        let r_last = last.right_weight(self.max);
        if r_last > 0.0 && self.max > last.mean {
            let frac = ((index - cum) / r_last).clamp(0.0, 1.0);
            Some(last.mean + frac * (self.max - last.mean))
        } else {
            Some(last.mean)
        }
    }

    /// Approximate cumulative distribution function `P(X <= x)` from centroids.
    ///
    /// Exact for atomic point masses (including `min`, `max`, and coalesced duplicate
    /// values); linearly interpolated between adjacent centroid means otherwise.
    pub fn cdf(&mut self, x: f64) -> f64 {
        self.compress();
        if self.centroids.is_empty() || self.total_weight <= 0.0 || x.is_nan() {
            return 0.0;
        }
        if x < self.min {
            return 0.0;
        }
        if x >= self.max {
            return 1.0;
        }

        let n = self.total_weight;
        let first = &self.centroids[0];
        let l0 = first.left_weight(self.min);
        if x < first.mean {
            if l0 > 0.0 && first.mean > self.min {
                let frac = (x - self.min) / (first.mean - self.min);
                return ((frac * l0) / n).clamp(0.0, 1.0);
            }
            return 0.0;
        }

        let mut cum = l0;
        for i in 0..self.centroids.len() {
            let cur = &self.centroids[i];
            cum += cur.point_weight(self.min, self.max);
            if x == cur.mean {
                // Include any adjacent centroids sharing the exact same mean.
                if i + 1 < self.centroids.len() && self.centroids[i + 1].mean == x {
                    cum += cur.right_weight(self.max) + self.centroids[i + 1].left_weight(self.min);
                    continue;
                }
                return (cum / n).clamp(0.0, 1.0);
            }
            if i + 1 < self.centroids.len() {
                let next = &self.centroids[i + 1];
                let delta = cur.right_weight(self.max) + next.left_weight(self.min);
                if x < next.mean {
                    if delta > 0.0 && next.mean > cur.mean {
                        let frac = (x - cur.mean) / (next.mean - cur.mean);
                        return ((cum + frac * delta) / n).clamp(0.0, 1.0);
                    }
                    return (cum / n).clamp(0.0, 1.0);
                }
                cum += delta;
            }
        }

        let last = &self.centroids[self.centroids.len() - 1];
        let r_last = last.right_weight(self.max);
        if r_last > 0.0 && self.max > last.mean {
            let frac = ((x - last.mean) / (self.max - last.mean)).clamp(0.0, 1.0);
            ((cum + frac * r_last) / n).clamp(0.0, 1.0)
        } else {
            (cum / n).clamp(0.0, 1.0)
        }
    }

    /// Approximate fraction of values exactly equal to `value`, used for constant-baseline PSI.
    pub fn point_mass_fraction(&mut self, value: f64) -> f64 {
        self.compress();
        if self.centroids.is_empty() || self.total_weight <= 0.0 {
            return 0.0;
        }
        let value = if value == 0.0 { 0.0 } else { value };
        if self.min == value && self.max == value {
            return 1.0;
        }
        if value < self.min || value > self.max {
            return 0.0;
        }
        let w: f64 = self
            .centroids
            .iter()
            .filter(|c| c.atomic && c.mean == value)
            .map(|c| c.weight)
            .sum();
        (w / self.total_weight).clamp(0.0, 1.0)
    }

    /// Return the sorted centroid means (after compressing pending buffered values).
    pub fn centroid_means(&mut self) -> Vec<f64> {
        self.compress();
        self.centroids.iter().map(|c| c.mean).collect()
    }

    /// Return the largest centroid mean strictly below `upper`, if one exists.
    pub fn largest_centroid_below(&mut self, upper: f64) -> Option<f64> {
        self.compress();
        self.centroids
            .iter()
            .rev()
            .map(|c| c.mean)
            .find(|&m| m < upper)
    }

    /// Approximate weighted mean of values `<= threshold` using centroids.
    pub fn tail_mean_le(&mut self, threshold: f64) -> Option<f64> {
        self.compress();
        let mut weighted_sum = 0.0_f64;
        let mut weight = 0.0_f64;
        for c in &self.centroids {
            if c.mean <= threshold {
                weighted_sum += c.mean * c.weight;
                weight += c.weight;
            } else {
                break;
            }
        }
        if weight > 0.0 {
            let mean = weighted_sum / weight;
            mean.is_finite().then_some(mean)
        } else if !self.centroids.is_empty() && threshold >= self.min {
            let mean = 0.5 * (self.min + threshold);
            mean.is_finite().then_some(mean)
        } else {
            None
        }
    }

    /// Approximate weighted mean of values `>= threshold` using centroids.
    pub fn tail_mean_ge(&mut self, threshold: f64) -> Option<f64> {
        self.compress();
        let mut weighted_sum = 0.0_f64;
        let mut weight = 0.0_f64;
        for c in self.centroids.iter().rev() {
            if c.mean >= threshold {
                weighted_sum += c.mean * c.weight;
                weight += c.weight;
            } else {
                break;
            }
        }
        if weight > 0.0 {
            let mean = weighted_sum / weight;
            mean.is_finite().then_some(mean)
        } else if !self.centroids.is_empty() && threshold <= self.max {
            let mean = 0.5 * (threshold + self.max);
            mean.is_finite().then_some(mean)
        } else {
            None
        }
    }

    pub fn into_histogram(mut self, bins: usize) -> Vec<(f64, f64, usize)> {
        self.compress();
        if self.centroids.is_empty() || bins == 0 {
            return Vec::new();
        }
        let lo = self.min;
        let hi = self.max;
        if lo == hi {
            return vec![(lo, hi, self.total_weight as usize)];
        }
        let width = hi / bins as f64 - lo / bins as f64;
        if !width.is_finite() || width <= 0.0 {
            return vec![(lo, hi, self.total_weight as usize)];
        }
        let mut counts = vec![0.0_f64; bins];
        for c in &self.centroids {
            let idx_f = (c.mean / width - lo / width).floor();
            let idx = if idx_f.is_nan() || idx_f < 0.0 {
                0usize
            } else {
                (idx_f as usize).min(bins - 1)
            };
            counts[idx] += c.weight;
        }
        counts
            .into_iter()
            .enumerate()
            .map(|(i, w)| {
                (
                    lo + i as f64 * width,
                    if i + 1 == bins {
                        hi
                    } else {
                        lo + (i + 1) as f64 * width
                    },
                    w.round() as usize,
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accurate_on_uniform_distribution() {
        let mut td = TDigest::new(150.0);
        for i in 0..10_000 {
            td.add(i as f64);
        }
        assert_eq!(td.count(), 10_000);
        assert_eq!(td.min(), Some(0.0));
        assert_eq!(td.max(), Some(9_999.0));
        assert!((td.quantile(0.5).unwrap() - 5_000.0).abs() < 100.0);
        assert!((td.quantile(0.99).unwrap() - 9_900.0).abs() < 50.0);
        assert!((td.quantile(0.01).unwrap() - 100.0).abs() < 50.0);
    }

    #[test]
    fn handles_empty_and_single_value() {
        let mut td = TDigest::new(100.0);
        assert_eq!(td.quantile(0.5), None);
        assert_eq!(td.cdf(0.0), 0.0);
        td.add(42.0);
        assert_eq!(td.quantile(0.0), Some(42.0));
        assert_eq!(td.quantile(0.5), Some(42.0));
        assert_eq!(td.quantile(1.0), Some(42.0));
        assert_eq!(td.cdf(41.9), 0.0);
        assert_eq!(td.cdf(42.0), 1.0);
        assert_eq!(td.point_mass_fraction(42.0), 1.0);
        assert_eq!(td.point_mass_fraction(0.0), 0.0);
    }

    #[test]
    fn cdf_exact_on_binary_point_masses_and_accurate_on_uniform() {
        let mut bin = TDigest::new(150.0);
        for _ in 0..50 {
            bin.add(0.0);
        }
        for _ in 0..950 {
            bin.add(1.0);
        }
        assert!((bin.cdf(0.0) - 0.05).abs() < 1e-9);
        assert!((bin.cdf(0.5) - 0.05).abs() < 1e-9);
        assert!((bin.cdf(0.99) - 0.05).abs() < 1e-9);
        assert!((bin.cdf(1.0) - 1.0).abs() < 1e-9);
        assert_eq!(bin.cdf(-0.1), 0.0);
        assert_eq!(bin.quantile(0.5), Some(1.0));
        assert_eq!(bin.quantile(0.05), Some(0.0));
        assert_eq!(bin.quantile(0.051), Some(1.0));

        // Multi-batch (> max_buffer) zero-inflated stream preserves exact zero point mass.
        let mut zi = TDigest::new(100.0);
        for i in 0..3_000 {
            if i % 2 == 0 {
                zi.add(if i % 4 == 0 { 0.0 } else { -0.0 });
            } else {
                zi.add((i as f64) - 1_500.0);
            }
        }
        assert!((zi.point_mass_fraction(0.0) - 0.5).abs() < 1e-9);

        // Symmetric {-1.0, +1.0} must never report phantom mass at 0.0.
        let mut sym = TDigest::new(100.0);
        for _ in 0..500 {
            sym.add(-1.0);
            sym.add(1.0);
        }
        assert_eq!(sym.point_mass_fraction(0.0), 0.0);

        let mut td = TDigest::new(150.0);
        for i in 0..10_000 {
            td.add(i as f64);
        }
        for q in [0.1, 0.25, 0.5, 0.75, 0.9] {
            let est = td.cdf(q * 10_000.0);
            assert!((est - q).abs() < 0.02, "q={q} est={est}");
        }
    }
}
