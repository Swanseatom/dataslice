# Design Notes

`dataslice` is structured as a thin CLI and interactive TUI (`dataslice-cli`) over a pure, reusable core library (`dataslice-core`) built directly on Apache Arrow (`arrow` + `parquet` + `arrow-ipc` + `arrow-json`).

## Why `arrow` + `parquet` (instead of `polars`)?
- Smaller dependency graph and faster incremental builds.
- Direct control over record-batch streaming, Parquet column projection pushdown, and bounded memory usage.
- Clear boundary for writing custom statistical kernels (`t-digest`, online `PairWelford`, PSI/KS, ES/CVaR).

## Architecture

- **`crates/core` (`dataslice-core`)** — pure library with zero terminal dependencies:
  - `io`: unified streaming `RecordBatch` reader for Parquet (`.parquet`/`.pq`), CSV (`.csv`), Arrow IPC file & stream (`.arrow`/`.ipc`/`.feather`, with LZ4/ZSTD decompression and `ARROW1`/`FEA1` magic dispatch), and JSONL/NDJSON (`.jsonl`/`.ndjson`), with deduplicated column projection (`ProjectionMask::roots`, `CsvReaderBuilder::with_projection`, native IPC projection, and schema-projected JSONL decoding) and Parquet footer-based memory estimation (`estimate_numeric_memory_bytes`).
  - `arrow_ext`: shared Arrow numeric/temporal helpers, Howard Hinnant epoch-day formatting, and closed-form `O(present.len())` weekday gap counting.
  - `stats`: exact linear-interpolation quantiles, lower/upper tail Expected Shortfall (CVaR), skewness, excess kurtosis, quantile-binned PSI with boundary point-mass protection, exact two-sample KS, streaming `t-digest` PSI (`compute_psi_tdigest`) and KS (`compute_ks_tdigest`, including left-hand limits via `next_down()`), IQR-relative scale-shift detection, and sentinel hints.
  - `stats::tdigest`: self-contained merging T-Digest with alternating merge direction (`k₁` arcsine scale function), `-0.0` normalization, equal-mean pre-coalescing, atomic point-mass tracking (`Centroid::atomic`), and weight-conserving `cdf()`/`quantile()` inverses for bounded-memory quantiles, histograms, approximate ES, and streaming drift.
  - `profile`: column-level health triage (nulls, `NaN`/`±Inf`, sentinels, whitespace/case variants, weekday coverage gaps), `--group-by` slicing, and exact vs. `--streaming` modes.
  - `diff`: schema drift, `rayon`-parallelized numeric drift (exact or `--streaming` `t-digest` PSI/KS, scale shift, null shift, total finite-loss flag), category drift (`MAX_CATEGORICAL_DISTINCT = 1_001`), date coverage drift, and keyed historical restatement checks (exact `i128` ints, `EpochNs` timestamps, `Int ↔ Float` widening support, duplicate-key warnings, `ArrayFormatter` fallback).
  - `join`: parallel left/right scanning, key dtype mismatch, whitespace/null keys, saturating `u128`/`i128` SQL left-join fan-out forecast, `O(1)`-space top-5 orphan sample, and date window overlap.
  - `corr`: zero-row-storage streaming Pearson (`O(K²)` `PairWelford`) and single-pass pre-ranked Spearman (`Vec<f64>` with `NAN` sentinel, falling back to pairwise ranking only when missing values are present).
  - `check`: declarative JSON quality rules (`max_null_pct`, `min`, `max`, `allowed_values`, `unique`, `no_whitespace`, `pattern` via linear-time `regex`, exact `i128`/int↔float/epoch-ns `lte_column` & `gte_column`, `max_age_days` timeliness, and conditional `when: RowPredicate` + `allow_empty_match`) with `#[serde(deny_unknown_fields)]`, logical-null awareness (`NullArray`/`DictionaryArray`), DQ dimensions, severities, rationales, typed `DimensionStatus`, `list_rule_packs()`, `infer_rules()`, strict validation, and non-finite float failures.
  - `provenance`: streaming SHA-256 input/output hashing (`sha2`), pre-analysis `RunSnapshot` TOCTOU verification, `open_regular_file()` (`O_NONBLOCK` + `fstat`), `verify_manifest()` tamper/relocation verification, and Unix `O_DIRECTORY`-pinned atomic single/multi-file writers.
  - `gen`: deterministic, zero-dependency PRNG streaming `65_536`-row Arrow batches directly to Parquet (`O(BATCH_ROWS)` memory).

- **`crates/cli` (`dataslice-cli`)** — thin frontend over `dataslice-core`:
  - `main`: `clap` derive CLI, auto-streaming threshold (`--streaming-threshold-mb`), CI exit codes, and `BrokenPipe`-safe stdout writes.
  - `fmt`: shared compact numeric formatting, version prefix normalization, non-empty string trimming, and terminal control-character sanitization.
  - `evidence`: self-contained dossier export (`report.html`, `report.md`, `report.json`, `manifest.json`) with atomic multi-file directory writes and SHA-256 checksums.
  - `render`: `comfy-table` + `owo-colors` terminal output with `NO_COLOR`/non-TTY gating for the 24-bit ANSI correlation heatmap.
  - `markdown` & `html`: full section parity with proper CommonMark (`md_code` vs `md_cell`) and single-pass HTML escaping (`&#39;`).
  - `tui`: interactive `ratatui` explorer (`explore`) and drift drill-down (`diff --tui`) with `/` search, `l` log-scale histograms, sorting, `Ctrl+C`, and panic-safe `ratatui::init()`/`restore()`.

## Key Trade-offs
- **Exact vs. approximate quantiles & streaming `diff`:** Exact sorting is used when numeric columns fit comfortably in memory (giving exact ES/CVaR and KS). Above `--streaming-threshold-mb` (estimated from Parquet footer metadata without decoding pages, or file size for CSV/IPC/JSONL), `dataslice` automatically switches to bounded-memory `t-digest` + one-pass moments. In `diff --streaming`, numeric drift memory is bounded (`TDigest` PSI/KS + moments) while `--key` restatement tracking remains exact `O(N_keys)`.
- **Sentinel detection:** Common numeric sentinels (`-999`, `-9999`, `999999`) and string placeholders (`""`, `"NA"`, `"N/A"`, `"null"`) are flagged as *hints*, never silently dropped.
- **Scale/unit shift heuristic:** Median ratio is used only when `|p50| > 0.25 * IQR` on both sides, falling back to IQR ratio for zero-centered distributions so sample median noise doesn't cause false positives.
- **CI strictness:** Quality gates (`check`, `evidence`, `--fail-on-severity`, `--fail-on-psi`, `--fail-on-schema-change`, `--fail-on-fanout`) fail explicitly on unknown rule fields, non-finite floats, non-numeric bounds, and total finite-value loss.
- **Provenance & Evidence Dossiers (`dataslice-core::provenance`, `dataslice evidence`):**
  - Streaming `64 KiB`-buffered SHA-256 hashing (`sha2`) keeps memory constant on multi-GB inputs.
  - Pre-analysis `RunSnapshot` (`size`, `mtime`, and Unix `(dev, ino)`) detects mid-run TOCTOU mutations before provenance finalizes, and Unix writes pin the destination directory handle (`O_DIRECTORY` + `fstatat` + `openat(..., O_CREAT | O_EXCL)` + `renameat`) so symlink swaps cannot overwrite analyzed inputs.
  - `dataslice evidence` bundles `check` (with DQ dimension rollups, severities, and rationales), `profile`, optional `diff`, input/output SHA-256 checksums, and an explicit non-certification disclaimer into `report.html`, `report.md`, `report.json`, and `manifest.json`.
  - No database, workflow server, or PDF renderer dependency — HTML dossiers print cleanly to PDF from any browser.
