# Unit Test Discipline & Failure SOP — `groai-fi-datastore-shared` (`Datastore.shared`)

This rule governs Python (`>=3.9`), `uv`, `pytest` / `unittest`, and `ruff` verification for `groai-fi-datastore-shared` (`src/groai_fi_datastore_shared/Binance/` and `tests/`). All changes touching Parquet storage or S3 scripts must strictly uphold [`PRICE_PARQUET_V3_SPEC.md`](../../PRICE_PARQUET_V3_SPEC.md) and match the GitHub Actions matrix (Python `3.9`, `3.11`, `3.12`) in [`.github/workflows/publish.yml`](../../.github/workflows/publish.yml).

---

## 1. Core Principle: "Stop the Line" (`pytest` + `ruff` + `price_parquet_v3` Contract)

- **Zero Tolerance for Failing Offline Tests or New Lint Errors**: Every change must pass `make test` (`uv run --extra dev pytest tests/ -v --tb=short -m "not integration"`) with exit code `0` and pass `make lint` (`uv tool run ruff check src/ tests/ conftest.py`, scoped via `[tool.ruff].extend-exclude` in [`pyproject.toml`](../../pyproject.toml)).
- **Bytecode Warning Gate**: All package sources must compile with zero `SyntaxWarning`s (`tests/Binance/test_package_compile_warnings.py` — e.g., never leave tuple-parenthesized `assert (...)` expressions).
- **Parquet v3 Schema Integrity**: Every Parquet writer (`write_parquet_to_s3`, `write_parquet_v3_local`, `_shape_df`, merge/backfill/remove scripts) must enforce [`PRICE_PARQUET_V3_SPEC.md`](../../PRICE_PARQUET_V3_SPEC.md) across `prices_v3.parquet`, `usdm_perp_1m_v3.parquet`, and `usdm_perp_funding_v3.parquet`:
  - `date` is the Parquet row-group index (`TIMESTAMP(UTC, μs)` — never naive, never `RangeIndex`).
  - `yymm` is `BYTE_ARRAY` + `RLE_DICTIONARY` (`pc.dictionary_encode`), never plain string.
  - `exchange` and `symbol` live **only** in the Hive S3/directory path (`exchange=X/symbol=Y/`), never as columns inside Parquet files.
  - Snappy compression (`compression="snappy"`) and no duplicate `date` timestamps within a symbol.
- **Deterministic Offline Execution**: Default CI and local unit suites run with **zero live Binance API calls** and **zero live S3 network I/O**, using `unittest.mock`, seeded `random.Random(...)`, and isolated `tmp_path` / `mkdtemp` directories.

---

## 2. The 3-Bucket Triage Model

When any `pytest` or `ruff` check fails, classify it before editing code:

```
                            ┌─► 1. Production / Schema Bug ──► Fix package code; KEEP test assertions intact
                            │
[Failed pytest / ruff]  ────┼─► 2. Spec Evolution          ──► Update tests, docs, & spec together
                            │
                            └─► 3. Harness / Environment   ──► Fix .venv (`uv sync`), temp cleanup, or .env
```

### Bucket 1: Regression / Production / Schema Bug
- **Symptom**: Broken `price_parquet_v3` contract (`date` missing UTC tz or not index, non-dict `yymm`, `exchange`/`symbol` leaking into file columns), dataset target mixing, duplicate timestamps, broken `.write.lock` stale-lock recovery, `DuckDB`/`PyArrow`/`s3fs` serialization/quoting bug, or Binance klines/funding pagination or Python `3.9` datetime parsing regression.
- **Resolution**: Fix production Python code in `src/groai_fi_datastore_shared/`. **Do not weaken or delete assertions** to force a pass.

### Bucket 2: Intentional Specification Evolution
- **Symptom**: Approved change to `PRICE_PARQUET_V3_SPEC.md`, CLI flags/exit codes (17 entrypoints in `pyproject.toml`), `cli/__init__.py` exports, merge threshold (`50`), or symbol discovery behavior.
- **Resolution**: Update `tests/` (including `test_cli_exports_and_docs.py`), docstrings, `README.md`, `PRICE_PARQUET_V3_SPEC.md`, `Binance/cli/README.md`, and `CHANGELOG.md` together to match the approved contract.

### Bucket 3: Test Harness / Environment Flakiness
- **Symptom**: Failure stems from environment setup rather than code under test:
  - Missing `pytest` or stale `.venv` shebangs — recreate/sync with `uv sync --extra dev --reinstall`.
  - Missing `.env` or missing `S3_BUCKET_NAME` / `BINANCE_API_KEY` when intentionally running `make test-integration` (`-m integration`; root `conftest.py` loads `.env` with `python-dotenv`).
  - Leaked `tempfile.mkdtemp` directories or leftover `*_test.parquet` test prefixes on S3.
- **Resolution**: Fix `.venv` (`uv sync --extra dev`), temp-dir `tearDown`, or `.env` configuration while keeping behavioral assertions intact.

---

## 3. Strict Anti-Patterns (Zero-Tolerance Violations)

1. **No Unmarked Live Network or S3 Calls**:
   - Every test that hits the Binance REST API or a live S3 bucket **MUST** be decorated with `@pytest.mark.integration` so `make test` (`-m "not integration"`) remains 100% offline.
2. **Production S3 Isolation**:
   - S3 integration tests **MUST** target an isolated `*_test.parquet` prefix (such as `prices_v3_test.parquet`, `usdm_perp_1m_v3_test.parquet`, or `usdm_perp_funding_v3_test.parquet`) — **never** `prices_v3.parquet`, `usdm_perp_1m_v3.parquet`, or `usdm_perp_funding_v3.parquet` — and must clean up via `delete_s3_prefix` inside `tearDown` / `finally`.
3. **No Skipping, Weakening, Hardcoded Secrets, or Live Bucket Literals**:
   - NEVER add `@pytest.mark.skip`, `@pytest.mark.xfail` to hide failures, commented-out `assert` checks, or trivial `assert True` placeholders.
   - NEVER hardcode API keys, S3 keys, `.env.*` secrets, or production S3 bucket names in `src/`, `tests/`, or docstrings; use `unittest.mock` in unit tests or `conftest.py` + `.env` in opt-in integration tests.
4. **Python 3.9 Compatibility & Rule Portability**:
   - Keep all non-legacy code and tests compatible with Python `3.9` (avoid unguarded `datetime.fromisoformat("...Z")` or Python 3.10+ runtime union syntax without `from __future__ import annotations`).
   - Never copy `.agents/rules/*.md` from another repository verbatim without verifying every referenced path, test command, and stack assumption.
5. **No Leaked Temp Files or Global Env Mutation**:
   - Use `tmp_path` or `tempfile.mkdtemp(prefix="groai_test_...")` with `shutil.rmtree(..., ignore_errors=True)` cleanup in `tearDown` / `tearDownClass`.
   - Use `monkeypatch` / `unittest.mock.patch.dict(os.environ, ...)` so environment mutations never bleed across tests.

---

## 4. Safety Guard & Required Coverage (`tests/Binance/`)

### Safety Guard
- **Default safe command (matches CI)**: `make test` (`uv run --extra dev pytest tests/ -v --tb=short -m "not integration"`).
- **Coverage check**: `make test-cov` (`COVERAGE_CORE=pytrace ... --cov=src/groai_fi_datastore_shared`).
- **Opt-in integration runs**: `make test-integration` (`-m integration`), only when live Binance/S3 verification is explicitly requested.

### Required Offline Coverage (`277` offline tests across `10` modules; `12` integration tests deselected)
- **`test_s3_scripts.py`**: S3 prefix/glob helpers, mocked `boto3` batch deletion (`1000`-key chunking, partial failure counts), single-symbol prefix/key deletion guardrails, folder-marker handling, `.staging.part.*` promotion & bounds validation, `backfill_fix_s3` Spot guard + `_sql_quote`/`_sql_ident`, `remove_symbol_s3` inclusive UTC date-range removal & `--dry-run`, and `TestSchemaContractUnit`.
- **`test_usdm_and_funding.py`**: `BinanceFuturesDownloader` pagination/retry/backoff, `PERPETUAL` filter, unclosed-candle drop, nullable `markPrice`, local/S3 USD-M & funding writers, `parquet_v3_utils`, `auto_update_prices_s3`, and `auto_update_usdm_s3` delisting protection.
- **`test_usdm_cli_guards.py`**: Dataset target isolation (`Spot` vs. `USD-M 1m` vs. `funding`), `--dataset all` root collision checks, finite non-negative `--pause` guards, and case-insensitive `--skip-symbols`.
- **`test_usdm_resample.py`**: DuckDB USD-M `1m` + summed-funding resampler (`15m`/`1h`/`4h`/`1d`), jitter snapping, missing-bar gap detection, `--format kf3d` CSV export, and mocked S3 routing.
- **`test_monkey_robustness.py`**: Seeded deterministic chaos/fuzzing (`random.Random`) for API pagination, `FileLock` stale/corrupt recovery, S3 deletion/bounds guards, CLI validation, and Parquet/DuckDB invariants.
- **`test_cli_exports_and_docs.py`**: `Binance/cli/__init__.py` `__all__` + script docstring parity against `pyproject.toml`, `CHANGELOG.md` / `README.md` / `PRICE_PARQUET_V3_SPEC.md` code-reference sync, and anti-regression checks on stale `DuckDB COPY` docstrings.
- **`test_package_compile_warnings.py`**: Bytecode compilation with zero `SyntaxWarning`s across `src/` + `BacktestOrder` runtime checks.
- **`test_save_price_parquet.py`**, **`test_get_last_price_date.py`**, **`test_list_and_remove_symbols.py`**: Local Spot storage, UTC `last_date` normalization, and local list/remove CLIs.
- **Integration-only modules (`@pytest.mark.integration`)**: `test_download_and_merge.py`, `test_get_klines.py` (plus marked integration classes in `test_s3_scripts.py` and `test_usdm_and_funding.py`).

---

## 5. 5-Step Debugging & Verification SOP (`uv` + `pytest` + `ruff`)

1. **Sync the dev environment**: `make install-dev` (`uv sync --extra dev`)
2. **Reproduce the failure in isolation**: `uv run --extra dev pytest tests/Binance/<test_file>.py -k "<test_name>" -v --tb=long`
3. **Inspect the full traceback and Parquet/mock output**: Classify into Bucket 1 (code/schema bug), Bucket 2 (spec evolution), or Bucket 3 (harness/env).
4. **Apply a surgical fix**: Keep changes tightly scoped to the verified root cause; preserve existing comments and schema invariants.
5. **Run the full offline suite and lint gate before reporting completion**:
   ```bash
   make test && make lint
   ```
   Verify exit code `0` (`0 failed`) after the final edit (run `uv build` as well when touching `pyproject.toml`, `__init__.py`, or packaging config).
