//! Minimal merging T-Digest (Dunning & Ertl) for bounded-memory streaming quantiles.

use std::f64::consts::PI;

#[derive(Debug, Clone, Copy)]
struct Centroid {
    mean: f64,
    weight: f64,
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
            });
            self.total_weight += 1.0;
        }

        merged.sort_unstable_by(|a, b| a.mean.total_cmp(&b.mean));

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
            let q0 = weight_so_far / n;
            let q1 = (weight_so_far + proposed) / n;
            // k_1 scale function: delta_k <= 1
            let dk = self.k1(q1) - self.k1(q0);
            if dk <= 1.0 {
                cur.mean += (c.mean - cur.mean) * (c.weight / proposed);
                cur.weight = proposed;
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
        if index < self.centroids[0].weight / 2.0 {
            let c0 = &self.centroids[0];
            let frac = if c0.weight > 0.0 {
                index / (c0.weight / 2.0)
            } else {
                0.0
            };
            return Some(self.min + frac * (c0.mean - self.min));
        }

        let mut weight_so_far = self.centroids[0].weight / 2.0;
        for i in 0..(self.centroids.len() - 1) {
            let left = &self.centroids[i];
            let right = &self.centroids[i + 1];
            let delta = (left.weight + right.weight) / 2.0;
            if weight_so_far + delta > index {
                let frac = (index - weight_so_far) / delta;
                return Some(left.mean + frac * (right.mean - left.mean));
            }
            weight_so_far += delta;
        }

        let last = self.centroids.last()?;
        let remaining = self.total_weight - weight_so_far;
        let frac = if remaining > 0.0 {
            ((index - weight_so_far) / remaining).clamp(0.0, 1.0)
        } else {
            1.0
        };
        Some(last.mean + frac * (self.max - last.mean))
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
        td.add(42.0);
        assert_eq!(td.quantile(0.0), Some(42.0));
        assert_eq!(td.quantile(0.5), Some(42.0));
        assert_eq!(td.quantile(1.0), Some(42.0));
    }
}
