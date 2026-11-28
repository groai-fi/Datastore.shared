---
trigger: always_on
---

# Unit Test Discipline & Failure SOP — `groai-fi-datastore-shared` (`Datastore.shared`)

This rule governs Python (`>=3.9`), `uv`, `pytest` / `unittest`, and `ruff` verification for `groai-fi-datastore-shared` (`src/groai_fi_datastore_shared/Binance/` and `tests/`). All changes touching Parquet storage or S3 scripts must strictly uphold [`PRICE_PARQUET_V3_SPEC.md`](../../PRICE_PARQUET_V3_SPEC.md) and match the GitHub Actions matrix (Python `3.9`, `3.11`, `3.12`) in [`.github/workflows/publish.yml`](../../.github/workflows/publish.yml).

---

## 1. Core Principle: "Stop the Line" (`pytest` + `ruff` + `price_parquet_v3` Contract)

- **Zero Tolerance for Failing Offline Tests or New Lint Errors**: Every change must pass `uv run --extra dev pytest tests/ -v --tb=short -m "not integration"` with exit code `0` and introduce zero `ruff` issues on modified files (`uv tool run ruff check <changed-files>`).
- **Parquet v3 Schema Integrity**: Every Parquet writer (`write_parquet_to_s3`, `_shape_df`, merge scripts) must enforce [`PRICE_PARQUET_V3_SPEC.md`](../../PRICE_PARQUET_V3_SPEC.md):
  - `date` is the Parquet row-group index (`TIMESTAMP(UTC, μs)` — never naive, never `RangeIndex`).
  - `yymm` is `BYTE_ARRAY` + `RLE_DICTIONARY` (`pc.dictionary_encode`), never plain string.
  - `exchange` and `symbol` live **only** in the Hive S3/directory path (`exchange=X/symbol=Y/`), never as columns inside S3 Parquet files.
  - Snappy compression (`compression="snappy"`) and no duplicate `date` timestamps within a symbol.
- **Deterministic Offline Execution**: Default CI and local unit suites run with **zero live Binance API calls** and **zero live S3 network I/O**, using `unittest.mock` and isolated temp directories.

---

## 2. The 3-Bucket Triage Model

When any `pytest` or `ruff` check fails, classify it before editing code:

```
                            ┌─► 1. Production / Schema Bug ──► Fix package code; KEEP test assertions intact
                            │
[Failed pytest / ruff]  ────┼─► 2. Spec Evolution          ──► Update fixture/assertions to approved spec
                            │
                            └─► 3. Harness / Environment   ──► Fix .venv (`uv sync`), temp cleanup, or .env
```

### Bucket 1: Regression / Production / Schema Bug
- **Symptom**: Broken `price_parquet_v3` contract (`date` missing UTC tz or not index, non-dict `yymm`, `exchange`/`symbol` leaking into file columns), duplicate timestamps, broken `.write.lock` stale-lock handling, `DuckDB`/`PyArrow`/`s3fs` serialization bug, or Binance klines pagination/datetime parsing regression.
- **Resolution**: Fix the production Python code in `src/groai_fi_datastore_shared/`. **Do not weaken or delete assertions** to force a pass.

### Bucket 2: Intentional Specification Evolution
- **Symptom**: Approved change to `PRICE_PARQUET_V3_SPEC.md`, CLI flags/exit codes (11 entrypoints in `pyproject.toml`), merge threshold (`50`), or symbol discovery behavior.
- **Resolution**: Update `tests/`, docstrings, `PRICE_PARQUET_V3_SPEC.md`, and `CHANGELOG.md` together to match the approved contract.

### Bucket 3: Test Harness / Environment Flakiness
- **Symptom**: Failure stems from environment setup rather than code under test:
  - Missing `pytest` / broken `.venv` symlinks — recreate/sync with `uv sync --extra dev`.
  - Missing `.env` or missing `S3_BUCKET_NAME` / `BINANCE_API_KEY` when intentionally running `-m integration` (root `conftest.py` loads `.env` with `python-dotenv`).
  - Leaked `tempfile.mkdtemp` directories or leftover `prices_v3_test.parquet` test prefixes on S3.
- **Resolution**: Fix `.venv` (`uv sync --extra dev`), temp-dir `tearDown`, or `.env` configuration while keeping behavioral assertions intact.

---

## 3. Strict Anti-Patterns (Zero-Tolerance Violations)

1. **No Unmarked Live Network or S3 Calls**:
   - Every test that hits the Binance REST API or a live S3 bucket **MUST** be decorated with `@pytest.mark.integration`. Never leave live calls unmarked so CI (`-m "not integration"`) remains 100% offline.
2. **Production S3 Isolation**:
   - S3 integration tests **MUST** target an isolated prefix such as `prices_v3_test.parquet` — **never** `prices_v3.parquet` — and must clean up via `delete_s3_prefix` inside `tearDown` / `finally`.
3. **No Skipping, Weakening, or Hardcoded Secrets**:
   - NEVER add `@pytest.mark.skip`, `@pytest.mark.xfail` to hide bugs, commented-out `assert` / `self.assert*` checks, or trivial `assert True` placeholders.
   - NEVER hardcode API keys, S3 keys, or bucket secrets in tests or fixtures; use `unittest.mock` in unit tests or `conftest.py` + `.env` in opt-in integration tests.
4. **No Leaked Temp Files or Global Env Mutation**:
   - Use `tmp_path` or `tempfile.mkdtemp(prefix="groai_test_...")` with guaranteed `shutil.rmtree(..., ignore_errors=True)` cleanup in `tearDown` / `tearDownClass`.
   - Use `monkeypatch.setenv` / `unittest.mock.patch.dict(os.environ, ...)` so environment mutations never bleed across tests.

---

## 4. Live-API / Production-Bucket Safety Guard & Required Offline Coverage

### Safety Guard
- **Default safe command (matches CI)**: `uv run pytest tests/ -v --tb=short -m "not integration"` (never run bare `pytest` without `-m "not integration"` unless explicitly verifying live Binance/S3 integration).
- **Opt-in integration runs**: Only execute `uv run pytest -m integration tests/ -v` when live Binance API and S3 bucket verification is explicitly requested.

### Required Offline Coverage (`-m "not integration"`)
- **`tests/Binance/test_s3_scripts.py`**: S3 prefix/glob helpers (`get_s3_prefix`, `get_s3_glob`), mocked `boto3` batch deletion (`1000`-key chunking, partial failure counts), symbol discovery/part counting/key listing, CLI `remove-symbol-s3` & `list-symbols-s3` exit codes, and `TestSchemaContractUnit` validating all `PRICE_PARQUET_V3_SPEC.md` rules via local PyArrow Parquet inspection.
- **`tests/Binance/test_save_price_parquet.py`**: Local initial write, incremental append, multiple sequential appends (dedup + monotonic UTC index + schema consistency), overwrite, and multi-symbol partition isolation.
- **`tests/Binance/test_get_last_price_date.py`**: Last-date extraction from `DatetimeIndex`, `date` column, and integer millisecond timestamps normalized to UTC.
- **`tests/Binance/test_list_and_remove_symbols.py`**: Local `binance-list-symbols` (`(merged)` vs `pending merge` > 50 parts) and `binance-remove-symbol` confirmation/isolation/exit codes.

---

## 5. 5-Step Debugging & Verification SOP (`uv` + `pytest` + `ruff`)

1. **Sync the dev environment**:
   ```bash
   uv sync --extra dev
   ```
2. **Reproduce the failure in isolation**:
   ```bash
   uv run pytest tests/Binance/test_s3_scripts.py -k "TestSchemaContractUnit" -v --tb=long
   ```
3. **Inspect the full traceback and Parquet/mock output**: Classify into Bucket 1 (code/schema bug), Bucket 2 (spec evolution), or Bucket 3 (harness/env).
4. **Apply a surgical fix**: Keep changes tightly scoped to the verified root cause; preserve existing comments and schema invariants.
5. **Run the full offline regression suite and lint modified files before reporting completion**:
   ```bash
   uv run --extra dev pytest tests/ -v --tb=short -m "not integration" && uv tool run ruff check <changed-files>
   ```
   Verify exit code `0` (`passed`, `deselected`, `0 failed`) after the final edit. *(Note: legacy files carry pre-existing `ruff` debt; fix all lint issues on files you touch without doing unrelated cleanups.)*
