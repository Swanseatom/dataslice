//! Deterministic pure-Rust synthetic dataset generator for demos and benchmarks.
//!
//! Streams 64K-row Arrow batches directly to Parquet so memory stays bounded even
//! for tens of millions of rows:
//!   - `trades_v1.parquet` (baseline dataset with whitespace/case dirtiness and `-999` sentinels)
//!   - `trades_v2.parquet` (refreshed drop with schema widening, added column, x100 unit shift,
//!     null spike, category rename, historical restatements, and an extra month)
//!   - `counterparties.parquet` (lookup table with duplicate keys and orphan keys)

use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Date32Array, Float32Array, Float64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use serde::Serialize;

use crate::Result;

const BATCH_ROWS: usize = 65_536;
// 2025-01-01 as Unix epoch days
const START_2025_DAY: i32 = 20_089;
// 2026-01-01 as Unix epoch days
const START_2026_DAY: i32 = 20_454;

#[derive(Debug, Clone, Serialize)]
pub struct GenReport {
    pub out_dir: String,
    pub baseline_rows: usize,
    pub v2_rows: usize,
    pub counterparties_rows: usize,
    pub files: Vec<String>,
}

/// Fast, deterministic XorShift64* PRNG (zero external dependencies).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn uniform(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }

    fn uniform_range(&mut self, lo: f64, hi: f64) -> f64 {
        lo + (hi - lo) * self.uniform()
    }

    fn range_usize(&mut self, n: usize) -> usize {
        (self.next_u64() as usize) % n.max(1)
    }

    fn normal(&mut self) -> f64 {
        let u1 = self.uniform().max(1e-12);
        let u2 = self.uniform();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }

    fn lognormal(&mut self, mean: f64, sigma: f64) -> f64 {
        (mean + sigma * self.normal()).exp()
    }

    fn exponential(&mut self, scale: f64) -> f64 {
        let u = (1.0 - self.uniform()).max(1e-12);
        -scale * u.ln()
    }
}

fn pick_segment(u: f64, renamed: bool) -> &'static str {
    if u < 0.40 {
        if renamed {
            "CORPORATE"
        } else {
            "CORP"
        }
    } else if u < 0.70 {
        "RETAIL"
    } else if u < 0.85 {
        "SOV"
    } else {
        "BANK"
    }
}

fn pick_currency(rng: &mut Rng) -> &'static str {
    let u = rng.uniform();
    let base = if u < 0.50 {
        "USD"
    } else if u < 0.75 {
        "EUR"
    } else if u < 0.90 {
        "GBP"
    } else {
        "JPY"
    };
    let d = rng.uniform();
    if d < 0.01 {
        "USD "
    } else if d < 0.015 {
        "eur"
    } else {
        base
    }
}

struct TradeRow {
    trade_id: String,
    cp_id: String,
    date: i32,
    seg: &'static str,
    ccy: &'static str,
    ead: f32,
    lgd: Option<f64>,
    spread: f64,
    maturity: f64,
    pnl: f64,
}

fn next_baseline_row(i: usize, n_cp: usize, rng: &mut Rng) -> TradeRow {
    let trade_id = format!("TRD_{i:07}");
    let cp_id = format!("CP_{:05}", rng.range_usize(n_cp));
    let date = START_2025_DAY + rng.range_usize(365) as i32;
    let seg = pick_segment(rng.uniform(), false);
    let ccy = pick_currency(rng);
    let ead = rng.lognormal(10.0, 1.1) as f32;
    let lgd_val = rng.uniform_range(0.05, 0.85);
    let lgd = (rng.uniform() >= 0.01).then_some(lgd_val);
    let spread = (0.015 + 0.006 * rng.normal()).abs();
    let mat = rng.exponential(4.0).clamp(0.1, 30.0);
    let maturity = if rng.uniform() < 0.005 { -999.0 } else { mat };
    let z = rng.normal();
    let scale = if rng.uniform() < 0.05 { 4500.0 } else { 1500.0 };
    let pnl = z * scale;
    TradeRow {
        trade_id,
        cp_id,
        date,
        seg,
        ccy,
        ead,
        lgd,
        spread,
        maturity,
        pnl,
    }
}

pub fn generate_sample_datasets(out_dir: &Path, n_rows: usize, seed: u64) -> Result<GenReport> {
    fs::create_dir_all(out_dir)?;
    let n_cp = (n_rows / 20).max(100);
    let n_new = (n_rows / 10).max(10);
    let total_v2 = n_rows + n_new;

    let v1_path = out_dir.join("trades_v1.parquet");
    let v2_path = out_dir.join("trades_v2.parquet");
    let cp_path = out_dir.join("counterparties.parquet");

    // Stream trades_v1.parquet in bounded-memory 64K-row batches.
    let s1 = Arc::new(Schema::new(vec![
        Field::new("trade_id", DataType::Utf8, false),
        Field::new("counterparty_id", DataType::Utf8, false),
        Field::new("as_of_date", DataType::Date32, false),
        Field::new("segment", DataType::Utf8, false),
        Field::new("currency", DataType::Utf8, false),
        Field::new("ead", DataType::Float32, false),
        Field::new("lgd", DataType::Float64, true),
        Field::new("credit_spread", DataType::Float64, false),
        Field::new("maturity_years", DataType::Float64, false),
        Field::new("pnl_10d", DataType::Float64, false),
    ]));
    {
        let mut rng = Rng::new(seed);
        let mut writer = ArrowWriter::try_new(File::create(&v1_path)?, s1.clone(), None)?;
        let mut start = 0usize;
        while start < n_rows {
            let len = (n_rows - start).min(BATCH_ROWS);
            let mut trade_ids = Vec::with_capacity(len);
            let mut cp_ids = Vec::with_capacity(len);
            let mut dates = Vec::with_capacity(len);
            let mut segs = Vec::with_capacity(len);
            let mut ccys = Vec::with_capacity(len);
            let mut eads = Vec::with_capacity(len);
            let mut lgds = Vec::with_capacity(len);
            let mut spreads = Vec::with_capacity(len);
            let mut maturities = Vec::with_capacity(len);
            let mut pnls = Vec::with_capacity(len);

            for i in start..(start + len) {
                let row = next_baseline_row(i, n_cp, &mut rng);
                trade_ids.push(row.trade_id);
                cp_ids.push(row.cp_id);
                dates.push(row.date);
                segs.push(row.seg);
                ccys.push(row.ccy);
                eads.push(row.ead);
                lgds.push(row.lgd);
                spreads.push(row.spread);
                maturities.push(row.maturity);
                pnls.push(row.pnl);
            }

            let batch = RecordBatch::try_new(
                s1.clone(),
                vec![
                    Arc::new(StringArray::from(trade_ids)),
                    Arc::new(StringArray::from(cp_ids)),
                    Arc::new(Date32Array::from(dates)),
                    Arc::new(StringArray::from(segs)),
                    Arc::new(StringArray::from(ccys)),
                    Arc::new(Float32Array::from(eads)),
                    Arc::new(Float64Array::from(lgds)),
                    Arc::new(Float64Array::from(spreads)),
                    Arc::new(Float64Array::from(maturities)),
                    Arc::new(Float64Array::from(pnls)),
                ],
            )?;
            writer.write(&batch)?;
            start += len;
        }
        writer.close()?;
    }

    // Stream trades_v2.parquet in 64K-row batches, replaying the baseline PRNG stream
    // so v2 matches v1's overlapping rows with O(BATCH_ROWS) memory!
    let s2 = Arc::new(Schema::new(vec![
        Field::new("trade_id", DataType::Utf8, false),
        Field::new("counterparty_id", DataType::Utf8, false),
        Field::new("as_of_date", DataType::Date32, false),
        Field::new("segment", DataType::Utf8, false),
        Field::new("currency", DataType::Utf8, false),
        Field::new("ead", DataType::Float64, false),
        Field::new("lgd", DataType::Float64, true),
        Field::new("credit_spread", DataType::Float64, false),
        Field::new("maturity_years", DataType::Float64, false),
        Field::new("pnl_10d", DataType::Float64, false),
        Field::new("collateral_haircut", DataType::Float64, false),
    ]));
    {
        let mut base_rng = Rng::new(seed);
        let mut v2_rng = Rng::new(seed.wrapping_add(0x9e37_79b9_7f4a_7c15));
        let mut writer = ArrowWriter::try_new(File::create(&v2_path)?, s2.clone(), None)?;
        let mut start = 0usize;
        while start < total_v2 {
            let len = (total_v2 - start).min(BATCH_ROWS);
            let mut trade_ids = Vec::with_capacity(len);
            let mut cp_ids = Vec::with_capacity(len);
            let mut dates = Vec::with_capacity(len);
            let mut segs = Vec::with_capacity(len);
            let mut ccys = Vec::with_capacity(len);
            let mut eads = Vec::with_capacity(len);
            let mut lgds = Vec::with_capacity(len);
            let mut spreads = Vec::with_capacity(len);
            let mut maturities = Vec::with_capacity(len);
            let mut pnls = Vec::with_capacity(len);
            let mut haircuts = Vec::with_capacity(len);

            for i in start..(start + len) {
                if i < n_rows {
                    let row = next_baseline_row(i, n_cp, &mut base_rng);
                    let ead_val = row.ead as f64;
                    let ead = if v2_rng.uniform() < 0.03 {
                        ead_val * v2_rng.uniform_range(1.02, 1.15)
                    } else {
                        ead_val
                    };
                    trade_ids.push(row.trade_id);
                    cp_ids.push(row.cp_id);
                    dates.push(row.date);
                    segs.push(if row.seg == "CORP" {
                        "CORPORATE"
                    } else {
                        row.seg
                    });
                    ccys.push(row.ccy);
                    eads.push(ead);
                    lgds.push(row.lgd);
                    spreads.push(row.spread * 100.0);
                    maturities.push(row.maturity);
                    pnls.push(row.pnl);
                } else {
                    trade_ids.push(format!("TRD_{i:07}"));
                    cp_ids.push(format!("CP_{:05}", v2_rng.range_usize(n_cp)));
                    dates.push(START_2026_DAY + v2_rng.range_usize(31) as i32);
                    segs.push(pick_segment(v2_rng.uniform(), true));
                    ccys.push(pick_currency(&mut v2_rng));
                    eads.push(v2_rng.lognormal(10.1, 1.1));
                    let lgd_val = v2_rng.uniform_range(0.05, 0.85);
                    lgds.push((v2_rng.uniform() >= 0.25).then_some(lgd_val));
                    spreads.push((0.016 + 0.006 * v2_rng.normal()).abs() * 100.0);
                    maturities.push(v2_rng.exponential(4.0).clamp(0.1, 30.0));
                    let z = v2_rng.normal();
                    let scale = if v2_rng.uniform() < 0.08 {
                        5500.0
                    } else {
                        2000.0
                    };
                    pnls.push(z * scale - 200.0);
                }
                haircuts.push(v2_rng.uniform_range(0.0, 0.35));
            }

            let batch = RecordBatch::try_new(
                s2.clone(),
                vec![
                    Arc::new(StringArray::from(trade_ids)),
                    Arc::new(StringArray::from(cp_ids)),
                    Arc::new(Date32Array::from(dates)),
                    Arc::new(StringArray::from(segs)),
                    Arc::new(StringArray::from(ccys)),
                    Arc::new(Float64Array::from(eads)),
                    Arc::new(Float64Array::from(lgds)),
                    Arc::new(Float64Array::from(spreads)),
                    Arc::new(Float64Array::from(maturities)),
                    Arc::new(Float64Array::from(pnls)),
                    Arc::new(Float64Array::from(haircuts)),
                ],
            )?;
            writer.write(&batch)?;
            start += len;
        }
        writer.close()?;
    }

    // Counterparties lookup with ~5% missing keys (orphans) and ~2% duplicates (fan-out)
    let mut cp_rng = Rng::new(seed.wrapping_add(0x517c_c1b7_2722_0a95));
    let mut keep_cp = Vec::with_capacity(n_cp);
    for i in 0..n_cp {
        if cp_rng.uniform() > 0.05 {
            keep_cp.push(format!("CP_{i:05}"));
        }
    }
    let dup_n = (keep_cp.len() / 50).max(1);
    let mut all_cp = keep_cp.clone();
    for _ in 0..dup_n {
        all_cp.push(keep_cp[cp_rng.range_usize(keep_cp.len())].clone());
    }
    const RATINGS: &[&str] = &["AAA", "AA", "A", "BBB", "BB", "B"];
    const COUNTRIES: &[&str] = &["US", "GB", "DE", "FR", "JP"];
    let s_cp = Arc::new(Schema::new(vec![
        Field::new("counterparty_id", DataType::Utf8, false),
        Field::new("rating", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
    ]));
    let cp_rows = all_cp.len();
    {
        let mut writer = ArrowWriter::try_new(File::create(&cp_path)?, s_cp.clone(), None)?;
        let mut start = 0usize;
        while start < cp_rows {
            let end = (start + BATCH_ROWS).min(cp_rows);
            let slice = all_cp[start..end].to_vec();
            let ratings: Vec<&'static str> = (0..slice.len())
                .map(|_| RATINGS[cp_rng.range_usize(RATINGS.len())])
                .collect();
            let countries: Vec<&'static str> = (0..slice.len())
                .map(|_| COUNTRIES[cp_rng.range_usize(COUNTRIES.len())])
                .collect();
            let batch = RecordBatch::try_new(
                s_cp.clone(),
                vec![
                    Arc::new(StringArray::from(slice)),
                    Arc::new(StringArray::from(ratings)),
                    Arc::new(StringArray::from(countries)),
                ],
            )?;
            writer.write(&batch)?;
            start = end;
        }
        writer.close()?;
    }

    Ok(GenReport {
        out_dir: out_dir.display().to_string(),
        baseline_rows: n_rows,
        v2_rows: total_v2,
        counterparties_rows: cp_rows,
        files: vec![
            v1_path.display().to_string(),
            v2_path.display().to_string(),
            cp_path.display().to_string(),
        ],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_valid_sample_parquet_files() {
        let dir = std::env::temp_dir().join("dataslice_test_gen");
        let report = generate_sample_datasets(&dir, 200, 42).unwrap();
        assert_eq!(report.baseline_rows, 200);
        assert_eq!(report.v2_rows, 220);
        assert!(dir.join("trades_v1.parquet").exists());
        assert!(dir.join("trades_v2.parquet").exists());
        assert!(dir.join("counterparties.parquet").exists());
        let _ = fs::remove_dir_all(&dir);
    }
}
