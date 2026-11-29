# Data Pipeline & S3 Guardrails — `groai-fi-datastore-shared`

Operational safety and correctness invariants for all Binance downloaders, S3 utilities, DuckDB readers, and CLI entrypoints in `src/groai_fi_datastore_shared/Binance/`.

---

## 1. Authoritative Parquet v3 Contract
- Read [`PRICE_PARQUET_V3_SPEC.md`](../../PRICE_PARQUET_V3_SPEC.md) before modifying any reader, writer, schema, or CLI.
- Write Parquet v3 files **only** via `write_parquet_to_s3` (`cli/s3_utils.py`) for S3 or `write_parquet_v3_local` (`cli/parquet_v3_utils.py`) for local disk. Never use `DuckDB COPY` to write Parquet v3 files (DuckDB omits `RLE_DICTIONARY` on `yymm` and pandas `date` index metadata).
- Local incremental writes must use millisecond-unique filenames (`part.<unix_ts_ms>.parquet`) under `FileLock(..., safety_buffer=0)` with atomic `os.replace`.

## 2. Dataset & Exchange Target Isolation
- Every Spot, USD-M kline, and funding CLI must enforce target isolation (`validate_spot_only_target`, `validate_usdm_kline_target`, `validate_usdm_funding_target` in `cli/shared.py`), including root-collision checks when `auto_update_usdm_s3` runs `--dataset all`.
- Enforce `1m`-only candles on `*_1m_*` roots (`usdm_perp_1m_v3.parquet`); resample downstream for `15m`/`1h`/`4h`/`1d` via `cli/usdm_resample.py`.
- Default active USD-M symbol discovery (`get_active_usdm_symbols`) to `contract_type="PERPETUAL"` and `status="TRADING"`; apply `--skip-symbols` case-insensitively (`symbol.upper()`).

## 3. S3 Deletion, Staged Compaction & SQL Safety
- Every S3 deletion or intra-partition copy (`delete_s3_prefix`, `delete_s3_keys`, `copy_s3_object`) must pass single-symbol scoping (`validate_s3_segment`, `validate_s3_root`, `validate_symbol_scoped_prefix`, `validate_symbol_scoped_keys`, preserving exact 0-byte `.../symbol=<SYM>/` folder markers).
- S3 compaction (`merge_parquet_prices_s3`), backfill (`backfill_fix_s3`), and partial date-range rewrites (`remove_symbol_s3 --start-date/--end-date`) must write to `.staging.part.<ts_ms>.parquet` (invisible to `part.*.parquet` readers), verify `COUNT(*)` and `(MIN(date), MAX(date))` via `get_count_and_bounds_s3`, promote via `copy_s3_object`, re-verify the promoted file, and clean up staging/partial files best-effort on failure.
- Escape every interpolated DuckDB S3 path, literal, and identifier via `_sql_quote` and `_sql_ident` (`cli/s3_utils.py`).

## 4. Fail-Fast Catch-Up, API Correctness & Exit Codes
- Before using `start_date_fallback` on S3 catch-up or returning `"nothing to merge"`, check `count_parts_s3(...) == 0` and pass `raise_on_error=True` to `get_max_date_s3` / `count_rows_s3` so transient S3 errors fail fast instead of triggering cold-start overwrites or false-green runs.
- In `BinanceFuturesDownloader`: drop unclosed live candles (`close_time >= end_ms` when `include_unclosed=False`), reject non-finite/negative floats (`math.isfinite`) on `pause`/`retry_backoff`/`max_retry_after` and `--pause`, coerce empty/missing pre-2023 `markPrice` to `NaN` while raising `ValueError` on invalid non-empty strings, and resume funding catch-up at `MAX(date) + 1ms` (never hardcode `+8h`).
- Batch/auto-update CLIs must exit non-zero (`sys.exit(1)`) whenever any symbol or exchange discovery step fails so cron callers (including `price-oracle-lf`) alert on failure.

## 5. Public-Repo Secret & Live-Bucket Hygiene
- Never commit `.env`, `.env.*` (only `.env.example`), credentials, or live bucket names in `src/`, `tests/`, or docstrings.
- Remember that files already tracked in Git ignore `.gitignore` until explicitly untracked (`git rm --cached`).

## 6. Downstream Consumer Contract & Release Sync (`price-oracle-lf`)
- Before changing signatures, defaults, or return semantics of `download_price_binance_s3.run_for_symbol`, `merge_parquet_prices_s3.run_for_symbol`, `auto_update_usdm_s3.main`, `s3_utils.list_s3_symbols`, or `s3_utils.count_parts_s3`, inspect `../price-oracle-lf/service/sync.py` and `../price-oracle-lf/service/usdm_sync.py` so the Railway cron callers remain compatible.
- Whenever adding or renaming CLIs, flags, or S3 roots, update `Binance/cli/__init__.py`, `README.md`, `PRICE_PARQUET_V3_SPEC.md`, and `Binance/cli/README.md` (verified by `tests/Binance/test_cli_exports_and_docs.py`).
- **Check cross-repo version parity after production changes**: Whenever production fixes, downloader/S3 guardrails, or CLI/schema features land on `Datastore.shared` `main`, compare `Datastore.shared` `pyproject.toml` (`main`), PyPI latest (`groai-fi-datastore-shared`), and `../price-oracle-lf/uv.lock`.
- **Keep `price-oracle-lf` synced on new releases**: When `Datastore.shared` `main` is ahead of PyPI or `../price-oracle-lf/uv.lock`, surface the drift explicitly and follow `.agents/skills/release-datastore-shared/SKILL.md` to cut a PyPI release and coordinate upgrading `../price-oracle-lf` (via `../price-oracle-lf/.agents/skills/release-price-oracle-lf/SKILL.md`) so the Railway Spot & USD-M crons stay closely synced.
