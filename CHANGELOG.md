# Changelog

## v0.3.2 (2026-11-29)
- **DuckDB USD-M `1m` + Summed-Funding Resampler (`#12`, `#14`)**:
  - Added `cli/usdm_resample.py` (`binance-resample-usdm` CLI, `resample_usdm`, `detect_missing_bar_gaps`, `export_kf3d_csv`) to resample `usdm_perp_1m_v3.parquet` and `usdm_perp_funding_v3.parquet` (S3 or local) into aligned `15m`, `1h`, `4h`, or `1d` bars with `SUM(funding_rate)`, `fundingTime` jitter snapping, and explicit gap reporting.
  - Guarded `--fail-on-gaps` before `--output-csv` creation/overwrite, aligned S3 `require_funding=False` zero-funding fallback via `count_parts_s3`, and tightened gap detection to flag `source_1m_count != expected_1m_per_bar` (`#14`).
- **Spot `1m` Unclosed Candle Protection (`#13`)**:
  - Updated `BinanceMarketDataDownloader.py` and `cli/download_price_binance_s3.py` to use UTC `datetime.now`, remove the `+1m` overshoot, clamp batch `endTime` to `to_millis`, advance multi-batch cursors by `+1ms`, and drop unclosed current-minute candles when `include_unclosed=False` (`int(k[6]) < to_millis`).
- **Release & Cross-Repo Sync Operations**:
  - Added `release-datastore-shared` and `s3-usdm-operations` agent skills and added the cross-repo `price-oracle-lf` version-sync guardrail in `.agents/rules/data-pipeline-and-s3-guardrails.md` and `AGENTS.md`.

## v0.3.1 (2026-11-28)
- **USD-M & Spot Delisting / Target Isolation & Input Validation**:
  - Restricted `get_active_usdm_symbols` to `contract_type="PERPETUAL"` by default so quarterly delivery contracts (`CURRENT_QUARTER`, `NEXT_QUARTER`) are excluded (`#3`).
  - Enforced Spot/USD-M kline/funding dataset target isolation via `validate_spot_only_target`, `validate_usdm_kline_target`, and `validate_usdm_funding_target`, plus normalized root-collision checks when `--dataset all` is passed to `binance-auto-update-usdm-s3` (`#4`, `#5`).
  - Guarded `binance-backfill-fix-s3` (`cli/backfill_fix_s3.py`) against non-Spot targets before opening DuckDB S3 connections, added `_sql_quote` and `_sql_ident` escaping in `cli/s3_utils.py`, quoted interpolated DuckDB S3 paths/identifiers, and aligned `merge_parquet_prices_s3` docstrings with PyArrow `write_parquet_to_s3` (`#4`).
  - Enforced finite non-negative float validation (`math.isfinite`) on `pause`, `retry_backoff`, and `max_retry_after` in `BinanceFuturesDownloader` and finite non-negative `--pause` across USD-M/funding CLIs, plus safe `Retry-After` `nan`/`inf` parsing (`#3`, `#5`).
  - Made `--skip-symbols` matching case-insensitive (`symbol.upper() in skip_symbols`) across `auto_update_prices`, `auto_update_prices_s3`, and `auto_update_usdm_s3` (`#5`).
- **S3 Deletion Guardrails, Date-Range Removal & Staged Compaction (`#9`)**:
  - Added single-symbol S3 deletion/copy guardrails and DuckDB bounds helpers in `cli/s3_utils.py` (`validate_s3_segment`, `validate_s3_root`, `validate_symbol_scoped_prefix`, `validate_symbol_scoped_keys` with 0-byte symbol folder marker support, `copy_s3_object`, `get_date_bounds_s3`, `get_count_and_bounds_s3`).
  - Added validated UTC date-range removal (`--start-date`, `--end-date`, Python 3.9–3.12 strict ISO-8601 parsing) and `--dry-run` preview to `binance-remove-symbol-s3` (`cli/remove_symbol_s3.py`), with upfront bucket validation and non-zero exit on partial whole-symbol delete failures.
  - Moved S3 compaction, backfill, and partial date-range rewrites (`cli/merge_parquet_prices_s3.py`, `cli/backfill_fix_s3.py`, `cli/remove_symbol_s3.py`) to non-globbed `.staging.part.<ts_ms>.parquet` staging with DuckDB `COUNT(*)` + `MIN(date)`/`MAX(date)` validation before promoting via `copy_s3_object` and best-effort staging/partial cleanup on errors.
- **Robustness, Tooling & Docs (`#6`, `#7`, `#8`)**:
  - Hardened `FileLock.acquire()` malformed JSON/timestamp stale-lock recovery (`Binance/helper.py`), added a deterministic offline monkey/chaos robustness test suite (`tests/Binance/test_monkey_robustness.py`, `#8`), fixed tuple assertions in `Binance/BacktestOrder.py`, and added bytecode compilation warning tests (`tests/Binance/test_package_compile_warnings.py`).
  - Scoped `[tool.ruff]` in `pyproject.toml`, added `make lint`, `make lint-all`, and `make format` targets (`#6`), exported all 19 modules and documented all 16 CLIs in `cli/__init__.py`, replaced stale `DuckDB COPY` upload docstrings in `download_price_binance_s3.py`, and synced `README.md`, `PRICE_PARQUET_V3_SPEC.md`, and `Binance/cli/README.md` (`#7`).

## v0.3.0 (2026-11-28)
- **Breaking CLI Renames**:
  - Renamed `binance-download-usdm` and `binance-download-usdm-s3` to `binance-download-usdm-perp-1m` and `binance-download-usdm-perp-1m-s3` (CLIs enforce `1m`-only candles; resample downstream for higher timeframes).
  - Renamed `binance-download-funding-rate` and `binance-download-funding-rate-s3` to `binance-download-usdm-perp-funding` and `binance-download-usdm-perp-funding-s3`.
- **Breaking Default S3 Root Renames**:
  - Updated default USD-M S3 roots to `usdm_perp_1m_v3.parquet` (extended `1m` klines) and `usdm_perp_funding_v3.parquet` (funding rates) under `exchange=BinanceUSDM`.
- **USD-M Auto-Update & Initial Delisting Protection**:
  - Added `binance-auto-update-usdm-s3` (`cli/auto_update_usdm_s3.py`) for S3 USD-M Perpetual `1m` kline and funding rate auto-catchup and compaction (`--dataset all|klines|funding`).
  - Added initial Binance `exchangeInfo` active-symbol filtering (`get_active_spot_symbols`, `get_active_usdm_symbols`) with `--skip-symbols` and `--include-inactive` overrides across Spot and USD-M auto-updaters.
- **Packaging**: Added PEP 639 license metadata in `pyproject.toml`, excluded `*.pkl` build artifacts, and synchronized `groai_fi_datastore_shared.__version__ = "0.3.0"`.

## v0.2.6 (2026-11-28)
- Documented USD-M Perpetual and funding rate CLIs, `PRICE_PARQUET_V3_SPEC.md` Rules 7–9, and hardening (`#1`): `next_kline_start` calendar-aware `1M` resume via `dateutil.relativedelta`, nullable `markPrice` handling, atomic `FileLock.refresh`, `count_rows_s3(..., distinct_col=...)`, numeric part-ID merge sorting, and `DuckDB` `LOAD httpfs` ordering.

## v0.2.5 (2026-11-28)
- Added `BinanceFuturesDownloader.py`, `cli/parquet_v3_utils.py`, USD-M kline/funding schemas in `schema.py`, and initial USD-M and funding rate CLI downloaders.

## v0.2.4 (2026-04-14)
- Implemented `PRICE_PARQUET_V3_SPEC.md` strict Parquet v3 schema enforcement (`date` UTC `us` index, dictionary-encoded `yymm`, Hive-only `exchange`/`symbol`).
- Added `cli/s3_utils.py` (`write_parquet_to_s3` via PyArrow + `s3fs`, replacing `DuckDB COPY` writes), `binance-backfill-fix-s3` (`cli/backfill_fix_s3.py`), and split `schema.py` file vs. Hive columns.

## v0.2.3 (2026-04-12)
- Added missing `joblib>=1.2.0` runtime dependency in `pyproject.toml`.

## v0.2.2 (2026-04-11)
- Minor README formatting update and package version bump.

## v0.2.1
- Added S3 native CLI tools (download, merge, list, remove) powered by DuckDB.
- Added local filesystem parity scripts (`binance-list-symbols`, `binance-remove-symbol`).
- Removed file-based loggers from scripts to make them cleanly executable as a pip package.
- Overhauled test infrastructure with robust `pytest` unit and integration tests.
- Configured root `conftest.py` with `python-dotenv` for local testing against live S3 buckets.
- Fixed a `pandas` datetime parsing issue caused by variable Binance API responses.

## v0.1.2
- **Docs**: Updated `binance-auto-update` CLI flags in README.
- **Chore**: Configured OIDC-based Trusted Publishing for PyPI and forced Node 24 for publishing workflows.
- **Test**: Marked Binance integration tests to properly exclude them from CI workflows.

## v0.1.1
- **Refactor**: Removed manual `sys.path` hacks in favor of strict package-based imports.
- **Refactor**: Deprecated `get_project_root`, implemented lazy Binance client, and enforced absolute paths for storage.
- **Test**: Updated test assertions to explicitly use UTC.

## v0.1.0
- Initial package structure and commit.
