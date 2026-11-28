# price\_parquet\_v3 Schema Specification

> **Antigravity rule — enforced by AI assistant.**  
> Before writing any code that reads from or writes to `prices_v3.parquet/`,
> `usdm_perp_1m_v3.parquet/`, or `usdm_perp_funding_v3.parquet/` (local or S3),
> check every rule in this document. A violation is a data bug, not a style issue.

---

## Purpose

This document is the **authoritative schema contract** for all Parquet v3 datasets written by
`groai-fi-datastore-shared` (current S3 bucket: `stashed-bento-3z1jiwv2yj7`):
- `prices_v3.parquet` — Binance Spot `1m` OHLCV (`exchange=Binance`)
- `usdm_perp_1m_v3.parquet` — Binance USD-M Perpetual extended `1m` klines (`exchange=BinanceUSDM`, `1m`-only; resample downstream for `15m`/`1h`/`4h`/`1d` `DS-*` snapshots)
- `usdm_perp_funding_v3.parquet` — Binance USD-M Perpetual funding rates (`exchange=BinanceUSDM`)

Writers **MUST** conform to every rule below. Violations break downstream services:
ATR estimator, backtester, DuckDB resampling queries, and `read_data`.

---

## S3 & Local Layout

```
s3://<bucket>/prices_v3.parquet/               # Spot OHLCV
  exchange=Binance/
    symbol=BTCUSDT/
      part.00000.parquet      ← merged canonical file
      part.<unix_ts>.parquet  ← incremental append (merged periodically)

s3://<bucket>/usdm_perp_1m_v3.parquet/          # USD-M Perpetual extended 1m klines
  exchange=BinanceUSDM/
    symbol=BTCUSDT/
      part.<unix_ts_ms>.parquet

s3://<bucket>/usdm_perp_funding_v3.parquet/     # USD-M Perpetual funding rates
  exchange=BinanceUSDM/
    symbol=BTCUSDT/
      part.<unix_ts_ms>.parquet
```

---

## Hive Partitioning Rule

| Column     | Location           | Rule                                                 |
|------------|--------------------|------------------------------------------------------|
| `exchange` | **S3 path ONLY**   | **MUST NOT** appear as a column inside the Parquet file |
| `symbol`   | **S3 path ONLY**   | **MUST NOT** appear as a column inside the Parquet file |

**Why?** Every row in `exchange=Binance/symbol=BTCUSDT/` has identical `exchange`/`symbol`
values — storing them in the file is 100% redundant. PyArrow, DuckDB, and Dask reconstruct
Hive partition columns from the path at read time. Including them in the file causes a
schema violation and doubles storage for those columns.

---

## File Data Schema

### 1. Spot OHLCV (`prices_v3.parquet`)

| Column   | Parquet Physical Type                       | Logical Type             | Index? |
|----------|---------------------------------------------|--------------------------|--------|
| `date`   | `INT64`                                     | `TIMESTAMP(UTC, μs)`     | ✅ YES |
| `yymm`   | `BYTE_ARRAY` + `RLE_DICTIONARY` encoding    | `STRING` (dict-encoded)  | ❌ No  |
| `open`   | `DOUBLE`                                    | —                        | ❌ No  |
| `high`   | `DOUBLE`                                    | —                        | ❌ No  |
| `low`    | `DOUBLE`                                    | —                        | ❌ No  |
| `close`  | `DOUBLE`                                    | —                        | ❌ No  |
| `volume` | `DOUBLE`                                    | —                        | ❌ No  |

### 2. USD-M Perpetual Extended 1m Klines (`usdm_perp_1m_v3.parquet`)

| Column                         | Parquet Physical Type                       | Logical Type            | Index? |
|--------------------------------|---------------------------------------------|-------------------------|--------|
| `date`                         | `INT64`                                     | `TIMESTAMP(UTC, μs)`    | ✅ YES |
| `yymm`                         | `BYTE_ARRAY` + `RLE_DICTIONARY` encoding    | `STRING` (dict-encoded) | ❌ No  |
| `open`                         | `DOUBLE`                                    | —                       | ❌ No  |
| `high`                         | `DOUBLE`                                    | —                       | ❌ No  |
| `low`                          | `DOUBLE`                                    | —                       | ❌ No  |
| `close`                        | `DOUBLE`                                    | —                       | ❌ No  |
| `volume`                       | `DOUBLE`                                    | —                       | ❌ No  |
| `quote_asset_volume`           | `DOUBLE`                                    | —                       | ❌ No  |
| `number_of_trades`             | `INT64`                                     | —                       | ❌ No  |
| `taker_buy_base_asset_volume`  | `DOUBLE`                                    | —                       | ❌ No  |
| `taker_buy_quote_asset_volume` | `DOUBLE`                                    | —                       | ❌ No  |

### 3. USD-M Perpetual Funding Rate (`usdm_perp_funding_v3.parquet`)

| Column         | Parquet Physical Type                    | Logical Type            | Index? |
|----------------|------------------------------------------|-------------------------|--------|
| `date`         | `INT64`                                  | `TIMESTAMP(UTC, μs)`    | ✅ YES |
| `yymm`         | `BYTE_ARRAY` + `RLE_DICTIONARY` encoding | `STRING` (dict-encoded) | ❌ No  |
| `funding_rate` | `DOUBLE`                                 | —                       | ❌ No  |
| `mark_price`   | `DOUBLE` (nullable / `NaN`)              | —                       | ❌ No  |

---

## Rules

### Rule 1 — `date` MUST be the Parquet row-group index

Writers must call `df.set_index("date")` (pandas) **before** passing the DataFrame to
the write function. A `RangeIndex` in the Parquet metadata is a write bug.

```python
# ✅ Correct
df = df.set_index("date")
write_parquet_to_s3(df, s3_path)

# ❌ Wrong — date is a regular column
df.reset_index(drop=True)
pq.write_table(pa.Table.from_pandas(df), ...)
```

### Rule 2 — `yymm` MUST be dictionary-encoded

Use `pyarrow.compute.dictionary_encode()` when building the PyArrow table.
DuckDB `COPY` does not produce dictionary encoding — use `pq.write_table()` via
`write_parquet_to_s3()` instead.

```python
# ✅ Correct (handled automatically by write_parquet_to_s3)
write_parquet_to_s3(df, s3_path)

# ❌ Wrong — DuckDB COPY writes plain string
con.execute(f"COPY df_view TO '{dest}' (FORMAT PARQUET, COMPRESSION SNAPPY)")
```

### Rule 3 — `exchange` and `symbol` MUST NOT be written as file columns

```python
# ✅ Correct — they only live in the S3 path
df = df[schema.price_parquet_file_columns]   # yymm, open, high, low, close, volume
df = df.set_index("date")

# ❌ Wrong — these are Hive partition columns
df["exchange"] = "Binance"
df["symbol"] = "BTCUSDT"
```

### Rule 4 — UTC timezone MUST be explicit

`date` must be `TIMESTAMP(isAdjustedToUTC=true, unit=MICROS)`.  
Naive / timezone-less timestamps are a schema violation.

```python
# ✅ Correct
df["date"] = pd.to_datetime(df["date"], unit="ms", utc=True)

# ❌ Wrong — naive timestamp with no timezone
df["date"] = pd.to_datetime(df["date"], unit="ms")   # no utc=True
```

### Rule 5 — Compression is Snappy

```python
# ✅ Correct
pq.write_table(table, path, filesystem=fs, compression="snappy")

# ❌ Wrong
pq.write_table(table, path, filesystem=fs)  # default is no compression
```

### Rule 6 — No duplicate timestamps per symbol

Each `date` value must be unique within a symbol's dataset across all part files.

### Rule 7 — Dataset & exchange isolation (Spot vs. USD-M Perp 1m vs. Funding Rate)

- USD-M Perpetual `1m` klines **MUST** be written under `usdm_perp_1m_v3.parquet` with `exchange=BinanceUSDM` (never mixed into Spot `prices_v3.parquet/exchange=Binance`).
- Roots named `*_1m_*` **MUST** store `1m` candles only; writers and CLIs **MUST** reject non-`1m` kline writes into `usdm_perp_1m_v3.parquet` (resample downstream from `1m` for `15m`/`1h`/`4h`/`1d` `DS-*` snapshots).
- USD-M Perpetual funding rates **MUST** be written under `usdm_perp_funding_v3.parquet` with `exchange=BinanceUSDM`.
- CLIs **MUST** enforce dataset target isolation (`validate_spot_only_target`, `validate_usdm_kline_target`, `validate_usdm_funding_target`), prevent colliding kline/funding roots in `binance-auto-update-usdm-s3` (`--dataset all`), and filter active USD-M contracts via `get_active_usdm_symbols(..., contract_type="PERPETUAL")` by default.
- Local incremental writes **MUST** use millisecond-unique filenames (`part.<unix_ts_ms>.parquet`) under `FileLock(..., safety_buffer=0)` with atomic `os.replace` so rapid consecutive runs never overwrite earlier parts or leave partial files.

### Rule 8 — USD-M extended klines types, pagination & catch-up

- `number_of_trades` **MUST** be `INT64` (`int64`); all price and volume columns (`open`, `high`, `low`, `close`, `volume`, `quote_asset_volume`, `taker_buy_base_asset_volume`, `taker_buy_quote_asset_volume`) **MUST** be `DOUBLE` (`float64`).
- `/fapi/v1/klines` pagination **MUST** advance with `cursor = last_open_time_ms + 1`, validate `1 <= limit <= 1500` (default `1000`), reject non-finite or negative `pause` / `retry_backoff` / `max_retry_after` values (`math.isfinite`), and drop unclosed live candles (`close_time >= end_ms`) by default (`include_unclosed=False`).
- Incremental catch-up **MUST** resume via `next_kline_start(MAX(date), tframe)` and exit with `0` rows written when `start_dt >= end_dt`. Note that `1M` monthly resume (using `dateutil.relativedelta(months=1)` so 28/29/31-day months are never skipped) applies **only** to the lower-level Python API (`next_kline_start`, `download_usdm_klines`, `iter_usdm_klines`); the `usdm_perp_1m_v3.parquet` dataset and `binance-download-usdm-perp-1m` / `binance-download-usdm-perp-1m-s3` / `binance-auto-update-usdm-s3` CLIs enforce `1m`-only candles (Rule 7).
- S3 catch-up **MUST** verify `count_parts_s3(...) == 0` before using `start_date_fallback`; if existing parts are present and `MAX(date)` cannot be read, writers **MUST** fail fast rather than silently re-downloading from `start_date_fallback`.

### Rule 9 — Funding rate nullable `mark_price` & millisecond-safe catch-up

- `date` **MUST** be populated from `fundingTime` (UTC).
- Pre-2023 Binance `/fapi/v1/fundingRate` rows return `markPrice: ""` or omit `markPrice`. Writers **MUST** coerce empty/missing `markPrice` to `NaN` (`float64`) and **MUST** fail fast (`ValueError`) on invalid non-empty strings rather than silently swallowing parse errors.
- `/fapi/v1/fundingRate` pagination **MUST** advance with `cursor = last_funding_time_ms + 1` (validate `1 <= limit <= 1000`), and incremental catch-up **MUST** resume at `MAX(date) + timedelta(milliseconds=1)` — never hardcode `+8h`, because symbols can have 1h/4h/8h schedules and millisecond-jittered `fundingTime` timestamps.

---

## Canonical Writers

**All code writing to S3 MUST use:**

```python
from groai_fi_datastore_shared.Binance.cli.s3_utils import write_parquet_to_s3

write_parquet_to_s3(df, s3_path)  # df must have date as index
```

**All USD-M / funding rate code writing to local disk MUST use:**

```python
from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import write_parquet_v3_local

write_parquet_v3_local(df, dest_path)  # atomic write via build_v3_parquet_table
```

DuckDB SQL (`read_parquet` / `SELECT`) is used **only** for read/merge queries
(with `_sql_quote` / `_sql_ident` escaping); `DuckDB COPY` is **never** permitted
for writing `price_parquet_v3` files.

### S3 Deletion Guardrails & Staging Promotion

- **Single-symbol deletion scope**: All S3 deletions and intra-partition copies (`delete_s3_prefix`, `delete_s3_keys`, `copy_s3_object`) enforce validated `<root>/exchange=<X>/symbol=<Y>/` scoping via `validate_s3_segment`, `validate_s3_root`, `validate_symbol_scoped_prefix`, and `validate_symbol_scoped_keys`.
- **Non-globbed staging promotion**: S3 compaction (`merge_parquet_prices_s3`), backfill (`backfill_fix_s3`), and partial date-range rewrites (`remove_symbol_s3` with `--start-date` / `--end-date`) write first to `.staging.part.<ts_ms>.parquet` (invisible to `part.*.parquet` readers), validate staging row count and `(MIN(date), MAX(date))` bounds via DuckDB (`get_count_and_bounds_s3`), promote via `copy_s3_object`, re-verify the promoted part row count, and only then delete staging + snapshotted `old_keys` (cleaning up staging or partial promoted files best-effort on failure).

---

## Python Validation Checklist

Run this after any write to verify spec compliance:

```python
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs, os

fs = s3fs.S3FileSystem(
    endpoint_url=os.environ["S3_ENDPOINT_URL"],
    key=os.environ["S3_ACCESS_KEY_ID"],
    secret=os.environ["S3_SECRET_ACCESS_KEY"],
)

path = "stashed-bento-3z1jiwv2yj7/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"
schema = pq.read_schema(path, filesystem=fs)

# Rule 1 & Rule 4: date is the index (in pandas metadata), has UTC timezone and us unit
assert "date" in schema.names
assert pa.types.is_timestamp(schema.field("date").type)
assert schema.field("date").type.unit == "us", f"Got unit={schema.field('date').type.unit}"
assert schema.field("date").type.tz == "UTC", f"Got tz={schema.field('date').type.tz}"
index_cols = schema.pandas_metadata.get("index_columns", [])
assert "date" in index_cols, "date must be the pandas index"

# Rule 2: yymm is dictionary-encoded
assert pa.types.is_dictionary(schema.field("yymm").type), \
    f"yymm must be dict-encoded, got {schema.field('yymm').type}"

# Rule 3: exchange and symbol NOT in file
assert "exchange" not in schema.names, "exchange must not be a file column"
assert "symbol" not in schema.names,   "symbol must not be a file column"

print("✅ Schema complies with price_parquet_v3 spec")
```

---

## Code References

| Constant / Function | File | Purpose |
|---|---|---|
| `schema.price_parquet_file_columns` | `schema.py` | Canonical list of Spot file-level data columns |
| `schema.price_parquet_hive_columns` | `schema.py` | Partition columns (path only) |
| `schema.usdm_kline_parquet_file_columns` | `schema.py` | Canonical list of USD-M extended kline file columns |
| `schema.funding_rate_parquet_file_columns` | `schema.py` | Canonical list of funding rate file columns |
| `download_usdm_klines`, `iter_usdm_klines`, `download_funding_rate`, `iter_funding_rate`, `get_active_usdm_symbols`, `interval_to_timedelta`, `next_kline_start`, `_validate_non_negative_finite` | `BinanceFuturesDownloader.py` | Pure-API UTC fetchers, `PERPETUAL` active-symbol discovery, retry/backoff & finite-float checks, chunked iterators & calendar-aware resume |
| `write_parquet_to_s3(df, path)`, `get_max_date_s3`, `count_rows_s3`, `get_date_bounds_s3`, `get_count_and_bounds_s3`, `validate_s3_segment`, `validate_s3_root`, `validate_symbol_scoped_prefix`, `validate_symbol_scoped_keys`, `copy_s3_object`, `_sql_quote`, `_sql_ident` | `cli/s3_utils.py` | Compliant S3 write (delegates to `build_v3_parquet_table`: UTC `us` index + dict `yymm`), DuckDB S3 read/bounds helpers, single-symbol deletion/copy guards & SQL escaping |
| `ensure_utc`, `build_v3_parquet_table`, `write_parquet_v3_local` | `cli/parquet_v3_utils.py` | Compliant local atomic v3 write, UTC normalization & `MAX(date)` lookup |
| `validate_spot_only_target`, `validate_usdm_kline_target`, `validate_usdm_funding_target`, `normalize_target_root`, `validate_non_negative_finite`, `parse_skip_symbols`, `get_active_spot_symbols` | `cli/shared.py` | Dataset/exchange isolation guards, finite `--pause` checks, case-insensitive `--skip-symbols`, and Spot `exchangeInfo` active-symbol discovery |
| `run_for_symbol(...)` | `cli/merge_parquet_prices_s3.py` | Staging-promoted, schema-preserving S3 compaction across Spot, USD-M, and funding rate datasets |
| `run_for_symbol(...)` | `cli/backfill_fix_s3.py` | Spot-only staging-promoted one-shot legacy S3 backfill schema fixer (`prices_v3.parquet`) |
| `remove_date_range_for_symbol(...)`, `run(...)` | `cli/remove_symbol_s3.py` | Guarded S3 whole-symbol removal, validated UTC date-range rewrite (`--start-date`/`--end-date`), and `--dry-run` preview |
| `main(...)`, `parse_arguments(...)` | `cli/auto_update_usdm_s3.py` | S3 USD-M Perpetual `1m` kline & funding rate auto-updater with root-collision guard & compaction |
| `_shape_df(df, symbol, exchange)` | `cli/download_price_binance_s3.py` | Shapes raw Spot klines to spec |
| `resample_usdm`, `detect_missing_bar_gaps`, `export_kf3d_csv`, `build_resample_sql`, `run` | `cli/usdm_resample.py` | DuckDB USD-M `1m` + summed-funding resampler (`15m`/`1h`/`4h`/`1d`, local & S3, `close_ts_ms`, gap detection) |
| `download_usdm_binance[_s3].py`, `download_funding_rate_binance[_s3].py` | `cli/` | Local & S3 CLIs for USD-M extended `1m` klines & funding rates |

---

*Last updated: 2026-11-28 · Applies to bucket: `stashed-bento-3z1jiwv2yj7`*
