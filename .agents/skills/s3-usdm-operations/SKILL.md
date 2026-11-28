---
name: s3-usdm-operations
description: >-
  Operational runbook for live S3 Spot/USD-M market data tasks: BUCKET_* to S3_*
  env mapping, isolated *_test.parquet smoke tests, rate-limited backfills, S3
  part compaction, DuckDB continuity audits, dry-run date-range removal, and
  binance-resample-usdm exports. Use when running live S3 downloads, backfills,
  merges, removals, or resampling queries.
---

# S3 & USD-M Operational Runbook

## 1. Load & Map S3 Credentials Safely
`groai-fi-datastore-shared` CLIs read `S3_*` vars (`S3_ENDPOINT_URL`, `S3_BUCKET_NAME`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`) plus `BINANCE_API_KEY` / `BINANCE_API_SECRET`. If `.env` uses Railway's `BUCKET_*` names, map them in the shell without editing tracked files:

```bash
set -a && source .env && set +a
export S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-$BUCKET_ENDPOINT}"
export S3_BUCKET_NAME="${S3_BUCKET_NAME:-$BUCKET_NAME}"
export S3_ACCESS_KEY_ID="${S3_ACCESS_KEY_ID:-$BUCKET_ACCESS_KEY_ID}"
export S3_SECRET_ACCESS_KEY="${S3_SECRET_ACCESS_KEY:-$BUCKET_SECRET_ACCESS_KEY}"
```

## 2. Isolated Smoke Test Before Live Runs
Before touching production prefixes (`prices_v3.parquet`, `usdm_perp_1m_v3.parquet`, `usdm_perp_funding_v3.parquet`) after a code or dependency change:
1. Run `make test-integration` (uses `prices_v3_test.parquet`) or test a single symbol against `*_v3_test.parquet` (`binance-download-usdm-perp-1m-s3 --price-root usdm_perp_1m_v3_test.parquet ...`, `binance-merge-parquet-s3 --price-root usdm_perp_1m_v3_test.parquet ...`).
2. Clean up test prefixes immediately after verification with `binance-remove-symbol-s3 --price-root <test_root> --exchange <EX> --symbol <SYM> --yes`.

## 3. Backfill & Rate-Limit Budgeting
- Always use a consistent global UTC window (`--start-date YYYY/MM/DD --end-date YYYY/MM/DD`) across multi-symbol research backfills to prevent uneven start dates or holdout contamination.
- **Parallel IP weight budget**: Binance Futures enforces a `2,400` weight/min IP limit. When running **2** parallel `binance-download-usdm-perp-1m-s3` workers on one machine, pass `--pause 0.30` (instead of default `0.15`) to avoid `429` / `418` bans.
- Run `binance-download-usdm-perp-funding-s3` for the same symbol list and window (`funding` is lightweight; `--pause 0.1` is normally sufficient).

## 4. Compaction, Inventory & DuckDB Continuity Audit
1. Check symbol inventory and part counts:
   ```bash
   uv run binance-list-symbols-s3 --price-root usdm_perp_1m_v3.parquet --exchange BinanceUSDM
   uv run binance-list-symbols-s3 --price-root usdm_perp_funding_v3.parquet --exchange BinanceUSDM
   ```
2. Compact fragmented symbols (> 1 part after backfill, or > 50 parts in steady state):
   ```bash
   uv run binance-merge-parquet-s3 --price-root usdm_perp_1m_v3.parquet --exchange BinanceUSDM --symbol <SYM>
   ```
3. Verify zero gaps and zero duplicate `date` timestamps via DuckDB (`configure_duckdb_s3`) or `binance-resample-usdm` gap reporting before handing datasets off to downstream consumers.

## 5. Safe Date-Range or Symbol Removal
Always run `--dry-run` first; date-only `--start-date` / `--end-date` bounds are **inclusive** in UTC (`00:00:00Z` through `23:59:59.999999Z`):
```bash
uv run binance-remove-symbol-s3 --price-root <ROOT> --exchange <EX> --symbol <SYM> \
  --start-date YYYY/MM/DD --end-date YYYY/MM/DD --dry-run
```
Inspect the matched row/part counts, then re-run with `--yes` only after explicit user confirmation.

## 6. Resampling USD-M `1m` + Summed Funding (`binance-resample-usdm`)
Use `binance-resample-usdm` (or `groai_fi_datastore_shared.Binance.cli.usdm_resample.resample_usdm`) to build `15m`, `1h`, `4h`, or `1d` bars with `SUM(funding_rate)` snapped into half-open `(open, close]` bars (or `--format kf3d` 7-column CSVs for `kf3d-ou-stat-arb-cpp`). Check the reported `GapReport` (`missing_bars`, `incomplete_bars`) and pass `--fail-on-gaps` in strict snapshot pipelines.
