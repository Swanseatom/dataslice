#!/usr/bin/env python3
"""Generate realistic synthetic messy datasets for developing and benchmarking dataslice.

Produces:
  - trades_v1.parquet / trades_v1.csv (baseline dataset)
  - trades_v2.parquet / trades_v2.csv (refreshed drop with deliberate anomalies):
      * Schema change: added `collateral_haircut`, widened `ead` float32 -> float64
      * Unit/scale shift: `credit_spread` scaled x100 (decimal -> bps)
      * Null spike: `lgd` has elevated nulls in new rows
      * Category rename: "CORP" -> "CORPORATE"
      * Whitespace/case inconsistency: "USD " and "eur"
      * Sentinel values: -999 in `maturity_years`
      * Tail shock: fat-tailed negative `pnl_10d` outliers
      * Historical restatement: 3% of overlapping trade_ids have altered `ead`
      * Added month of `as_of_date`
  - counterparties.parquet (with duplicate keys and orphan keys for join-check)
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq


def make_dates(rng: np.random.Generator, n: int, start: date, days: int) -> list[date]:
    offsets = rng.integers(0, days, size=n)
    return [start + timedelta(days=int(d)) for d in offsets]


def generate(out_dir: Path, n_rows: int, seed: int) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # Shared baseline
    trade_ids = np.array([f"TRD_{i:07d}" for i in range(n_rows)])
    cp_ids = np.array([f"CP_{i:05d}" for i in rng.integers(0, max(100, n_rows // 20), size=n_rows)])

    ead_v1 = rng.lognormal(mean=10.0, sigma=1.1, size=n_rows).astype(np.float32)
    lgd_v1 = np.clip(rng.beta(2.0, 3.0, size=n_rows), 0.0, 1.0)
    spread_v1 = np.abs(rng.normal(loc=0.015, scale=0.006, size=n_rows))
    pnl_v1 = rng.standard_t(df=4, size=n_rows) * 1500.0
    maturity_v1 = np.clip(rng.exponential(scale=4.0, size=n_rows), 0.1, 30.0)

    # Inject a few sentinels and nulls into v1
    sentinel_idx = rng.choice(n_rows, size=max(1, n_rows // 200), replace=False)
    maturity_v1[sentinel_idx] = -999.0
    null_lgd_v1 = rng.random(n_rows) < 0.01
    lgd_v1_list = [None if m else float(x) for m, x in zip(null_lgd_v1, lgd_v1)]

    segments_v1 = rng.choice(["CORP", "RETAIL", "SOV", "BANK"], size=n_rows, p=[0.4, 0.3, 0.15, 0.15])
    currencies_v1 = rng.choice(["USD", "EUR", "GBP", "JPY"], size=n_rows, p=[0.5, 0.25, 0.15, 0.10])
    # Minor dirty currency values
    currencies_v1 = np.where(rng.random(n_rows) < 0.01, "USD ", currencies_v1)
    currencies_v1 = np.where(rng.random(n_rows) < 0.005, "eur", currencies_v1)

    dates_v1 = make_dates(rng, n_rows, date(2025, 1, 1), 365)

    t1 = pa.table(
        {
            "trade_id": trade_ids,
            "counterparty_id": cp_ids,
            "as_of_date": pa.array(dates_v1, type=pa.date32()),
            "segment": segments_v1,
            "currency": currencies_v1,
            "ead": pa.array(ead_v1, type=pa.float32()),
            "lgd": pa.array(lgd_v1_list, type=pa.float64()),
            "credit_spread": spread_v1,
            "maturity_years": maturity_v1,
            "pnl_10d": pnl_v1,
        }
    )

    # Build v2: overlapping rows + 10% new rows with an extra month
    n_new = max(10, n_rows // 10)
    trade_ids_new = np.array([f"TRD_{i:07d}" for i in range(n_rows, n_rows + n_new)])
    cp_ids_new = np.array([f"CP_{i:05d}" for i in rng.integers(0, max(100, n_rows // 20), size=n_new)])

    # Silent historical restatement on 3% of overlapping rows
    restate_mask = rng.random(n_rows) < 0.03
    ead_v2_old = ead_v1.astype(np.float64)
    ead_v2_old[restate_mask] *= rng.uniform(1.02, 1.15, size=int(restate_mask.sum()))
    ead_v2_new = rng.lognormal(mean=10.1, sigma=1.1, size=n_new)
    ead_v2 = np.concatenate([ead_v2_old, ead_v2_new])

    # Null spike in lgd on new rows
    lgd_v2_new = np.clip(rng.beta(2.0, 3.0, size=n_new), 0.0, 1.0)
    null_lgd_v2_new = rng.random(n_new) < 0.25
    lgd_v2_list = lgd_v1_list + [None if m else float(x) for m, x in zip(null_lgd_v2_new, lgd_v2_new)]

    # Unit/scale shift: credit_spread accidentally delivered in bps (x100)
    spread_v2_new = np.abs(rng.normal(loc=0.016, scale=0.006, size=n_new))
    spread_v2 = np.concatenate([spread_v1, spread_v2_new]) * 100.0

    # Slightly fatter negative tail in pnl_10d
    pnl_v2_new = rng.standard_t(df=3, size=n_new) * 2200.0 - 200.0
    pnl_v2 = np.concatenate([pnl_v1, pnl_v2_new])

    maturity_v2_new = np.clip(rng.exponential(scale=4.0, size=n_new), 0.1, 30.0)
    maturity_v2 = np.concatenate([maturity_v1, maturity_v2_new])

    # Category rename: "CORP" -> "CORPORATE"
    segments_v2_old = np.where(segments_v1 == "CORP", "CORPORATE", segments_v1)
    segments_v2_new = rng.choice(["CORPORATE", "RETAIL", "SOV", "BANK"], size=n_new, p=[0.4, 0.3, 0.15, 0.15])
    segments_v2 = np.concatenate([segments_v2_old, segments_v2_new])

    currencies_v2_new = rng.choice(["USD", "EUR", "GBP", "JPY"], size=n_new, p=[0.5, 0.25, 0.15, 0.10])
    currencies_v2 = np.concatenate([currencies_v1, currencies_v2_new])

    dates_v2 = dates_v1 + make_dates(rng, n_new, date(2026, 1, 1), 31)
    collateral_haircut = np.clip(rng.uniform(0.0, 0.35, size=n_rows + n_new), 0.0, 0.5)

    t2 = pa.table(
        {
            "trade_id": np.concatenate([trade_ids, trade_ids_new]),
            "counterparty_id": np.concatenate([cp_ids, cp_ids_new]),
            "as_of_date": pa.array(dates_v2, type=pa.date32()),
            "segment": segments_v2,
            "currency": currencies_v2,
            "ead": pa.array(ead_v2, type=pa.float64()),  # widened from float32
            "lgd": pa.array(lgd_v2_list, type=pa.float64()),
            "credit_spread": spread_v2,
            "maturity_years": maturity_v2,
            "pnl_10d": pnl_v2,
            "collateral_haircut": collateral_haircut,  # newly added column
        }
    )

    # Counterparties table with ~5% missing keys (orphans) and ~2% duplicate keys (fan-out)
    n_cp = max(100, n_rows // 20)
    keep_cp = np.array([f"CP_{i:05d}" for i in range(n_cp) if rng.random() > 0.05])
    dup_cp = rng.choice(keep_cp, size=max(1, len(keep_cp) // 50), replace=False)
    all_cp = np.concatenate([keep_cp, dup_cp])
    ratings = rng.choice(["AAA", "AA", "A", "BBB", "BB", "B"], size=len(all_cp))
    countries = rng.choice(["US", "GB", "DE", "FR", "JP"], size=len(all_cp))

    tcp = pa.table(
        {
            "counterparty_id": all_cp,
            "rating": ratings,
            "country": countries,
        }
    )

    pq.write_table(t1, out_dir / "trades_v1.parquet")
    pq.write_table(t2, out_dir / "trades_v2.parquet")
    pq.write_table(tcp, out_dir / "counterparties.parquet")

    # Also write CSV copies for format-parity testing
    pa_csv.write_csv(t1, out_dir / "trades_v1.csv")
    pa_csv.write_csv(t2, out_dir / "trades_v2.csv")

    print(f"Wrote synthetic datasets ({n_rows:,} baseline rows) to {out_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic datasets for dataslice.")
    parser.add_argument("--out", type=Path, default=Path("fixtures/sample"))
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate(args.out, args.rows, args.seed)


if __name__ == "__main__":
    main()
