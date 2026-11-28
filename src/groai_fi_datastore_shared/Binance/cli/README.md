# Binance CLI Entry Scripts (`groai_fi_datastore_shared.Binance.cli`)

This directory contains all installed CLI entry-point scripts and shared local/S3 helpers for `groai-fi-datastore-shared` (`v0.3.1`). All scripts use absolute `groai_fi_datastore_shared.*` imports and require no local path hacks or file loggers.

---

## Script Relationships

```
Spot 1m OHLCV:
  BinanceMarketDataDownloader.download_data_from_binance_1minute()
    ├─▶ download_price_binance.py      saves locally via Dask / PyArrow
    └─▶ download_price_binance_s3.py   reads MAX(date) via DuckDB httpfs, writes via PyArrow (write_parquet_to_s3)

USD-M Perpetual 1m Klines & Funding Rates:
  BinanceFuturesDownloader (iter_usdm_klines, iter_funding_rate, get_active_usdm_symbols)
    ├─▶ download_usdm_binance.py / download_funding_rate_binance.py         saves locally via PyArrow (write_parquet_v3_local)
    └─▶ download_usdm_binance_s3.py / download_funding_rate_binance_s3.py   reads MAX(date) via DuckDB httpfs, writes via PyArrow (write_parquet_to_s3)

Auto-Updaters & Maintenance:
  auto_update_prices.py      discovers local Spot symbols → updates + merges (Spot-only)
  auto_update_prices_s3.py   discovers S3 Spot symbols    → updates + merges (Spot-only)
  auto_update_usdm_s3.py     discovers S3 USD-M symbols   → updates 1m klines & funding + merges
  backfill_fix_s3.py         one-shot Spot S3 schema backfill fixer
```

---

## Registered CLI Commands (`pyproject.toml`)

### Local / Dual-Mode Commands (8)

| Command | Module & Entrypoint | Purpose |
|---|---|---|
| `binance-download-price` | `download_price_binance:run` | Download/append Spot OHLCV to local Parquet v3 (`--start_date` required) |
| `binance-merge-parquet` | `merge_parquet_prices:run` | Compact local Spot Parquet shards (Spot-only) |
| `binance-auto-update` | `auto_update_prices:main` | Auto-catchup & compact local Spot symbols (`--skip-symbols`, `--include-inactive`) |
| `binance-list-symbols` | `list_symbols:run` | Inspect local tracked symbols and part counts |
| `binance-remove-symbol` | `remove_symbol:run` | Remove a symbol's local Parquet directory |
| `binance-download-usdm-perp-1m` | `download_usdm_binance:run` | Download USD-M Perpetual `1m` extended klines locally (`1m`-only) |
| `binance-download-usdm-perp-funding` | `download_funding_rate_binance:run` | Download USD-M Perpetual funding rates locally |
| `binance-resample-usdm` | `usdm_resample:run` | DuckDB resampler for USD-M `1m` klines + summed funding (`15m`/`1h`/`4h`/`1d`, local or S3 via `--bucket`) |

### S3 Commands (9)

| Command | Module & Entrypoint | Purpose |
|---|---|---|
| `binance-download-price-s3` | `download_price_binance_s3:run` | Download/append Spot OHLCV directly to S3 via PyArrow (`write_parquet_to_s3`) |
| `binance-merge-parquet-s3` | `merge_parquet_prices_s3:run` | Stage, validate (`COUNT` & `MIN`/`MAX`), and compact S3 shards into `part.00000.parquet` across Spot, USD-M & funding |
| `binance-auto-update-s3` | `auto_update_prices_s3:main` | Auto-discover S3 Spot symbols, download gaps, merge when parts > threshold |
| `binance-list-symbols-s3` | `list_symbols_s3:run` | Inspect S3 symbols: last UTC date, part count, status |
| `binance-remove-symbol-s3` | `remove_symbol_s3:run` | Permanently delete S3 data (whole symbol or `--start-date`/`--end-date` UTC range; `--dry-run`, `--yes`) |
| `binance-backfill-fix-s3` | `backfill_fix_s3:run` | One-shot Spot-only staging-promoted backfill rewriting legacy S3 files to Parquet v3 |
| `binance-download-usdm-perp-1m-s3` | `download_usdm_binance_s3:run` | Download USD-M Perpetual `1m` extended klines to S3 (`usdm_perp_1m_v3.parquet`) |
| `binance-download-usdm-perp-funding-s3` | `download_funding_rate_binance_s3:run` | Download USD-M Perpetual funding rates to S3 (`usdm_perp_funding_v3.parquet`) |
| `binance-auto-update-usdm-s3` | `auto_update_usdm_s3:main` | Auto-update tracked S3 USD-M Perpetual `1m` klines and funding rates |

---

## S3 Architecture & Environment Variables

S3 scripts use:
- **DuckDB (`httpfs`)** for read/merge SQL queries (`get_max_date_s3`, `count_rows_s3`, `merge_parquet_prices_s3` `SELECT` reads with `_sql_quote` / `_sql_ident` escaping).
- **PyArrow + `s3fs`** (`s3_utils.write_parquet_to_s3` via `parquet_v3_utils.build_v3_parquet_table`) for all `price_parquet_v3` writes (`date` UTC `us` index, dictionary-encoded `yymm`, Hive-only `exchange`/`symbol`).
- **`boto3`** for S3 prefix listing and batch key deletion.

Required environment variables:

```bash
export S3_ENDPOINT_URL=https://t3.storageapi.dev
export S3_BUCKET_NAME=stashed-bento-3z1jiwv2yj7
export S3_ACCESS_KEY_ID=<your-key>
export S3_SECRET_ACCESS_KEY=<your-secret>
export BINANCE_API_KEY=<your-key>
export BINANCE_API_SECRET=<your-secret>
```

### S3 Data Layout

```text
s3://<bucket>/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/
  ├── part.00000.parquet
  └── part.<unix_ts>.parquet

s3://<bucket>/usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/
  └── part.<unix_ts_ms>.parquet

s3://<bucket>/usdm_perp_funding_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/
  └── part.<unix_ts_ms>.parquet
```

### Quick Usage Examples

```bash
# Local Spot download (--start_date is required)
binance-download-price --symbol BTCUSDT --tframe 1m --path /data/prices_v3.parquet --start_date 2024/01/01

# S3 Spot auto-update (use --skip-symbols or --include-inactive to override exchangeInfo filter)
binance-auto-update-s3 --exchange Binance --bucket my-bucket --tframe 1m

# S3 USD-M 1m klines & funding auto-update
binance-auto-update-usdm-s3 --bucket my-bucket --dataset all

# S3 USD-M merge compaction (preserve schema)
binance-merge-parquet-s3 --price-root usdm_perp_1m_v3.parquet --exchange BinanceUSDM --symbol BTCUSDT --bucket my-bucket

# S3 date-range preview/removal (non-destructive --dry-run, or --yes to apply)
binance-remove-symbol-s3 --symbol BTCUSDT --bucket my-bucket --start-date 2026/01/01 --end-date 2026/01/02 --dry-run

# USD-M 1m + summed-funding resampling (local or S3 via --bucket)
binance-resample-usdm --symbol BTCUSDT --timeframe 1h --start-utc 2025-01-01T00:00:00Z --end-utc 2026-11-28T00:00:00Z --bucket my-bucket --output-csv candles_1h_BTC.csv
```

---

## Shared Helper Modules

- **`shared.py`**: Target isolation validators (`validate_spot_only_target`, `validate_usdm_kline_target`, `validate_usdm_funding_target`, `normalize_target_root`), `validate_non_negative_finite`, `parse_skip_symbols`, `get_active_spot_symbols`, `copy_dir`, `del_dir`.
- **`s3_utils.py`**: `configure_duckdb_s3`, `_sql_quote`, `_sql_ident`, `validate_s3_segment`, `validate_s3_root`, `validate_symbol_scoped_prefix`, `validate_symbol_scoped_keys`, `get_s3_prefix`, `get_s3_glob`, `list_s3_symbols`, `list_part_keys`, `count_parts_s3`, `get_max_date_s3`, `count_rows_s3`, `get_date_bounds_s3`, `get_count_and_bounds_s3`, `copy_s3_object`, `write_parquet_to_s3`, `delete_s3_keys`, `delete_s3_prefix`.
- **`parquet_v3_utils.py`**: `ensure_utc`, `build_v3_parquet_table`, `write_parquet_v3_local`, `get_max_date_local`, `next_part_path`.

See the root [`README.md`](../../../../README.md) and [`PRICE_PARQUET_V3_SPEC.md`](../../../../PRICE_PARQUET_V3_SPEC.md) for the full contract and testing guide.
