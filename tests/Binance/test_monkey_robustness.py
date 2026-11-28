"""Deterministic seeded offline monkey/chaos robustness tests (GitHub Issue #8)."""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import random
import shutil
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from binance.exceptions import BinanceAPIException, BinanceRequestException

from groai_fi_datastore_shared.Binance import (
    BinanceFuturesDownloader as bfd,
)
from groai_fi_datastore_shared.Binance import (
    helper,
    schema,
)
from groai_fi_datastore_shared.Binance.cli import (
    auto_update_prices,
    auto_update_prices_s3,
    auto_update_usdm_s3,
    backfill_fix_s3,
    download_funding_rate_binance,
    download_funding_rate_binance_s3,
    download_price_binance,
    download_price_binance_s3,
    download_usdm_binance,
    download_usdm_binance_s3,
    list_symbols_s3,
    merge_parquet_prices,
    merge_parquet_prices_s3,
    remove_symbol_s3,
    s3_utils,
)
from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import write_parquet_v3_local

HEAVY_TRIAL_COUNT = 25
LIGHT_TRIAL_COUNT = 30


class _NoCloseDuckDBConnection:
    """Reuse a single DuckDB connection across seeded local chaos trials."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con

    def execute(self, *args, **kwargs):
        return self._con.execute(*args, **kwargs)

    def close(self) -> None:
        return None


def _assert_v3_parquet_file(
    path: Path,
    expected_columns: list[str],
    *,
    seed: int,
    context: str = "",
) -> pd.DataFrame:
    """Validate PRICE_PARQUET_V3_SPEC Rules 1-6 and return the DataFrame."""
    tag = f"[seed={seed}{', ' + context if context else ''}]"
    assert path.exists(), f"{tag} expected Parquet file at {path}"

    pq_schema = pq.read_schema(path)
    assert "date" in pq_schema.names, f"{tag} 'date' missing from Parquet schema: {pq_schema.names}"
    date_type = pq_schema.field("date").type
    assert pa.types.is_timestamp(date_type), f"{tag} 'date' type must be timestamp, got {date_type}"
    assert date_type.unit == "us", f"{tag} 'date' unit must be 'us', got {date_type.unit}"
    assert date_type.tz == "UTC", f"{tag} 'date' tz must be 'UTC', got {date_type.tz}"

    pandas_meta = pq_schema.pandas_metadata or {}
    index_cols = pandas_meta.get("index_columns", [])
    assert "date" in index_cols, f"{tag} Rule 1 failed: 'date' not in index_columns={index_cols}"

    yymm_type = pq_schema.field("yymm").type
    assert pa.types.is_dictionary(yymm_type), f"{tag} Rule 2 failed: 'yymm' must be dict-encoded, got {yymm_type}"

    assert "exchange" not in pq_schema.names, f"{tag} Rule 3 failed: 'exchange' leaked into {path.name}"
    assert "symbol" not in pq_schema.names, f"{tag} Rule 3 failed: 'symbol' leaked into {path.name}"

    pf = pq.ParquetFile(path)
    rg0 = pf.metadata.row_group(0)
    for col_idx in range(rg0.num_columns):
        comp = rg0.column(col_idx).compression
        assert comp == "SNAPPY", f"{tag} Rule 5 failed: column {col_idx} compression={comp}"

    df = pd.read_parquet(path)
    assert df.index.name == "date", f"{tag} DataFrame index name={df.index.name!r}, expected 'date'"
    assert isinstance(df.index, pd.DatetimeIndex), f"{tag} index is not DatetimeIndex: {type(df.index)}"
    assert str(df.index.tz) == "UTC", f"{tag} index tz={df.index.tz}, expected UTC"
    assert df.index.is_monotonic_increasing, f"{tag} Rule 6 failed: index not monotonic increasing"
    assert df.index.is_unique, f"{tag} Rule 6 failed: duplicate timestamps in {path.name}"
    assert list(df.columns) == expected_columns, (
        f"{tag} columns={list(df.columns)} != expected={expected_columns}"
    )
    return df


@contextlib.contextmanager
def _assert_raises_seeded(
    exc_type: type[BaseException],
    seed: int,
    context: str,
    *,
    match: str | None = None,
) -> Iterator[pytest.ExceptionInfo[Any]]:
    """Run pytest.raises and prefix DID NOT RAISE / match failures with [seed=...]."""
    try:
        with pytest.raises(exc_type, match=match) as exc_info:
            yield exc_info
    except (pytest.fail.Exception, AssertionError) as err:
        pytest.fail(f"[seed={seed}] {context}: {err}")


def _expected_usdm_klines_df(raw_rows: list[list]) -> pd.DataFrame:
    """Independent oracle shaping raw Binance /fapi/v1/klines payloads into v3 schema."""
    if not raw_rows:
        empty_index = pd.DatetimeIndex([], tz="UTC", name="date")
        empty_df = pd.DataFrame(index=empty_index)
        for col in schema.usdm_kline_parquet_file_columns:
            empty_df[col] = pd.Series(dtype=schema.usdm_kline_parquet[col])
        return empty_df

    deduped: dict[pd.Timestamp, dict[str, Any]] = {}
    for row in raw_rows:
        dt = pd.Timestamp(int(row[0]), unit="ms", tz="UTC")
        deduped[dt] = {
            "yymm": dt.strftime("%y%m"),
            "open": float(row[1]),
            "high": float(row[2]),
            "low": float(row[3]),
            "close": float(row[4]),
            "volume": float(row[5]),
            "quote_asset_volume": float(row[7]),
            "number_of_trades": np.int64(int(row[8])),
            "taker_buy_base_asset_volume": float(row[9]),
            "taker_buy_quote_asset_volume": float(row[10]),
        }

    sorted_dates = sorted(deduped)
    expected_df = pd.DataFrame.from_records(
        [deduped[dt] for dt in sorted_dates],
        index=pd.DatetimeIndex(sorted_dates, tz="UTC", name="date"),
    )
    expected_df["yymm"] = expected_df["yymm"].astype("string[pyarrow]")
    expected_df["number_of_trades"] = expected_df["number_of_trades"].astype("int64")
    return expected_df[schema.usdm_kline_parquet_file_columns]


def _expected_funding_rate_df(raw_rows: list[dict]) -> pd.DataFrame:
    """Independent oracle shaping raw Binance /fapi/v1/fundingRate dicts into v3 schema."""
    if not raw_rows:
        empty_index = pd.DatetimeIndex([], tz="UTC", name="date")
        empty_df = pd.DataFrame(index=empty_index)
        for col in schema.funding_rate_parquet_file_columns:
            empty_df[col] = pd.Series(dtype=schema.funding_rate_parquet[col])
        return empty_df

    deduped: dict[pd.Timestamp, dict[str, Any]] = {}
    for row in raw_rows:
        dt = pd.Timestamp(int(row["fundingTime"]), unit="ms", tz="UTC")
        raw_mark_price = row.get("markPrice")
        mark_price = float("nan") if raw_mark_price is None or raw_mark_price == "" else float(raw_mark_price)
        deduped[dt] = {
            "yymm": dt.strftime("%y%m"),
            "funding_rate": float(row["fundingRate"]),
            "mark_price": mark_price,
        }

    sorted_dates = sorted(deduped)
    expected_df = pd.DataFrame.from_records(
        [deduped[dt] for dt in sorted_dates],
        index=pd.DatetimeIndex(sorted_dates, tz="UTC", name="date"),
    )
    expected_df["yymm"] = expected_df["yymm"].astype("string[pyarrow]")
    expected_df["funding_rate"] = expected_df["funding_rate"].astype("float64")
    expected_df["mark_price"] = expected_df["mark_price"].astype("float64")
    return expected_df[["yymm", "funding_rate", "mark_price"]]


# ── Invariant #1: API Pagination & Retry Chaos ───────────────────────────────


def _make_api_exc(status_code: int, headers: dict[str, str] | None = None, body: str = '{"msg": "err"}') -> BinanceAPIException:
    resp = SimpleNamespace(headers=headers or {}, request=None)
    return BinanceAPIException(resp, status_code, body)


class _ScriptedFakeApi:
    """Deterministic fake Binance client sharing identical chaos pages & fault scripts."""

    def __init__(
        self,
        *,
        kline_pages: list[tuple[int, list]] | None = None,
        funding_pages: list[tuple[int, list[dict]]] | None = None,
        exchange_info_payload: dict | None = None,
        faults_by_call: dict[int, list[Exception]] | None = None,
    ) -> None:
        self._kline_pages = kline_pages or []
        self._funding_pages = funding_pages or []
        self._exchange_info_payload = exchange_info_payload
        self._faults_by_call = {k: list(v) for k, v in (faults_by_call or {}).items()}
        self.call_idx = 0
        self._logical_idx = 1

    def _maybe_raise(self) -> None:
        self.call_idx += 1
        faults = self._faults_by_call.get(self._logical_idx)
        if faults:
            raise faults.pop(0)
        self._logical_idx += 1

    def futures_klines(self, *, symbol: str, interval: str, startTime: int, endTime: int, limit: int) -> list:
        self._maybe_raise()
        for page_cursor, rows in self._kline_pages:
            if startTime <= page_cursor:
                return [list(r) for r in rows if int(r[0]) >= startTime][:limit]
        return []

    def futures_funding_rate(self, *, symbol: str, startTime: int, endTime: int, limit: int) -> list[dict]:
        self._maybe_raise()
        for page_cursor, rows in self._funding_pages:
            if startTime <= page_cursor:
                return [dict(r) for r in rows if int(r["fundingTime"]) >= startTime][:limit]
        return []

    def futures_exchange_info(self) -> dict:
        self._maybe_raise()
        assert self._exchange_info_payload is not None
        return self._exchange_info_payload


def _random_transient_fault(rng: random.Random) -> Exception:
    kind = rng.choice(["429", "5xx", "req", "timeout", "conn"])
    if kind == "429":
        hdr = rng.choice(
            [
                {},
                {"Retry-After": "0"},
                {"Retry-After": "0.25"},
                {"retry-after": "1.5"},
                {"Retry-After": "-3"},
                {"Retry-After": "nan"},
                {"Retry-After": "NaN"},
                {"Retry-After": "-inf"},
                {"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"},
                {"Retry-After": "abc"},
            ]
        )
        return _make_api_exc(429, headers=hdr, body='{"code": -1003, "msg": "rate limit"}')
    if kind == "5xx":
        return _make_api_exc(rng.choice([500, 502, 503, 504]), body='{"msg": "server"}')
    if kind == "req":
        return BinanceRequestException("network glitch")
    if kind == "timeout":
        return TimeoutError("timed out")
    return ConnectionError("connection reset")


class TestApiPaginationAndRetryChaos:
    """Invariant #1: Pagination, deduplication, unclosed candles, PERPETUAL filter, and Retry-After chaos."""

    def test_monkey_usdm_klines_pagination_and_retry_chaos(self) -> None:
        base_dt = datetime(2024, 3, 1, 0, 0, tzinfo=timezone.utc)
        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 1000 + trial
            rng = random.Random(seed)

            n_bars = 0 if trial == 0 else rng.randint(1, 110)
            limit = rng.randint(1, 15)
            chunk_rows = rng.randint(1, 25)
            include_unclosed = rng.choice([False, True])

            bars: list[list] = []
            cur_ms = int(base_dt.timestamp() * 1000) + rng.randint(0, 500) * 60_000
            for i in range(n_bars):
                if i > 0:
                    cur_ms += rng.randint(1, 5) * 60_000
                open_px = round(100.0 + rng.uniform(0.1, 50.0), 4)
                close_px = round(open_px + rng.uniform(-5.0, 5.0), 4)
                high_px = round(max(open_px, close_px) + rng.uniform(0.0, 2.0), 4)
                low_px = round(max(0.01, min(open_px, close_px) - rng.uniform(0.0, 2.0)), 4)
                vol = round(rng.uniform(0.5, 1000.0), 4)
                bars.append(
                    [
                        cur_ms,
                        f"{open_px:.4f}",
                        f"{high_px:.4f}",
                        f"{low_px:.4f}",
                        f"{close_px:.4f}",
                        f"{vol:.4f}",
                        cur_ms + 59_999,
                        f"{vol * close_px:.4f}",
                        rng.randint(1, 5000),
                        f"{vol * 0.5:.4f}",
                        f"{vol * close_px * 0.5:.4f}",
                        "0",
                    ]
                )

            end_ms = (cur_ms + 90_000) if bars else int(base_dt.timestamp() * 1000) + 600_000
            n_unclosed = rng.randint(0, 2)
            for j in range(n_unclosed):
                u_open = end_ms - 30_000 + j * 30_000
                bars.append(
                    [
                        u_open,
                        "120.0",
                        "121.0",
                        "119.0",
                        "120.5",
                        "10.0",
                        u_open + 59_999,
                        "1205.0",
                        42,
                        "5.0",
                        "602.5",
                        "0",
                    ]
                )

            start_dt = datetime.fromtimestamp((bars[0][0] if bars else int(base_dt.timestamp() * 1000)) / 1000.0, tz=timezone.utc)
            end_dt = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc)

            # Build paginated slices; inject within-page duplicates (keep="last") and shuffles.
            pages: list[tuple[int, list]] = []
            expected_raw: list[list] = []
            idx = 0
            while idx < len(bars):
                raw_slice = bars[idx : idx + limit]
                page_cursor = int(raw_slice[-1][0])
                mutated_page: list[list] = []
                for row in raw_slice:
                    if rng.random() < 0.25 and len(mutated_page) < limit:
                        stale_dup = list(row)
                        stale_dup[4] = "9999.9999"
                        mutated_page.append(stale_dup)
                    mutated_page.append(list(row))
                # Ensure page length reflects full/final semantics without dropping any unique row.
                mutated_page = mutated_page[: max(len(raw_slice), len(mutated_page))]
                while len(mutated_page) > limit:
                    # Drop an injected stale duplicate so all unique rows stay present.
                    for pos, cand in enumerate(mutated_page):
                        if cand[4] == "9999.9999":
                            mutated_page.pop(pos)
                            break
                    else:
                        break
                # Guarantee last unique row is preserved and track exact expected order.
                shuffled = list(mutated_page)
                rng.shuffle(shuffled)
                for r in shuffled:
                    if include_unclosed or int(r[6]) < end_ms:
                        expected_raw.append(list(r))
                pages.append((page_cursor, shuffled))
                idx += len(raw_slice)

            # Inject deterministic transient faults across API call indices.
            faults_by_call: dict[int, list[Exception]] = {}
            total_logical_calls = max(1, len(pages) + 1)
            for call_num in range(1, total_logical_calls + 1):
                if rng.random() < 0.55:
                    faults_by_call[call_num] = [_random_transient_fault(rng) for _ in range(rng.randint(1, 3))]

            dl_client = _ScriptedFakeApi(kline_pages=pages, faults_by_call=faults_by_call)
            it_client = _ScriptedFakeApi(kline_pages=pages, faults_by_call=faults_by_call)
            dl_sleeps: list[float] = []
            it_sleeps: list[float] = []

            dl_df = bfd.download_usdm_klines(
                "BTCUSDT",
                "1m",
                start_dt,
                end_dt,
                client=dl_client,
                limit=limit,
                pause=0.0,
                include_unclosed=include_unclosed,
                max_retries=8,
                retry_backoff=0.05,
                sleep_fn=dl_sleeps.append,
            )
            chunks = list(
                bfd.iter_usdm_klines(
                    "BTCUSDT",
                    "1m",
                    start_dt,
                    end_dt,
                    client=it_client,
                    limit=limit,
                    pause=0.0,
                    chunk_rows=chunk_rows,
                    include_unclosed=include_unclosed,
                    max_retries=8,
                    retry_backoff=0.05,
                    sleep_fn=it_sleeps.append,
                )
            )
            iter_df = pd.concat(chunks) if chunks else _expected_usdm_klines_df([])

            assert dl_df.index.name == "date", f"[seed={seed}] bad index name: {dl_df.index.name}"
            assert isinstance(dl_df.index, pd.DatetimeIndex), f"[seed={seed}] index must be DatetimeIndex"
            assert str(dl_df.index.tz) == "UTC", f"[seed={seed}] index tz must be UTC, got {dl_df.index.tz}"
            assert dl_df.index.is_monotonic_increasing, f"[seed={seed}] dates not monotonic increasing"
            assert dl_df.index.is_unique, f"[seed={seed}] duplicate dates in download_usdm_klines"
            assert "exchange" not in dl_df.columns and "symbol" not in dl_df.columns, (
                f"[seed={seed}] Hive columns leaked into klines DataFrame"
            )
            assert list(dl_df.columns) == schema.usdm_kline_parquet_file_columns, (
                f"[seed={seed}] unexpected columns: {list(dl_df.columns)}"
            )
            assert dl_df["number_of_trades"].dtype == np.int64, (
                f"[seed={seed}] number_of_trades dtype={dl_df['number_of_trades'].dtype}"
            )

            expected_df = _expected_usdm_klines_df(expected_raw)
            if not include_unclosed:
                unclosed_opens = {
                    pd.Timestamp(int(r[0]), unit="ms", tz="UTC")
                    for r in bars
                    if int(r[6]) >= end_ms
                }
                assert set(dl_df.index).isdisjoint(unclosed_opens), (
                    f"[seed={seed}] unclosed candles leaked with include_unclosed=False"
                )
            pd.testing.assert_frame_equal(
                dl_df,
                expected_df,
                obj=f"[seed={seed}] download_usdm_klines vs expected",
            )
            pd.testing.assert_frame_equal(
                dl_df,
                iter_df,
                obj=f"[seed={seed}] download_usdm_klines vs iter_usdm_klines",
            )

            prev_chunk_max: pd.Timestamp | None = None
            for c_idx, chunk_df in enumerate(chunks):
                assert len(chunk_df) > 0, f"[seed={seed}] empty chunk at index {c_idx}"
                assert chunk_df.index.is_monotonic_increasing and chunk_df.index.is_unique, (
                    f"[seed={seed}] chunk {c_idx} index not strictly increasing"
                )
                if prev_chunk_max is not None:
                    assert chunk_df.index.min() > prev_chunk_max, (
                        f"[seed={seed}] overlapping chunk boundary {chunk_df.index.min()} <= {prev_chunk_max}"
                    )
                prev_chunk_max = chunk_df.index.max()

            for s in (*dl_sleeps, *it_sleeps):
                assert math.isfinite(s) and 0.0 <= s <= 120.0, f"[seed={seed}] invalid sleep duration {s}"

    def test_monkey_funding_rate_and_retry_fail_fast_chaos(self) -> None:
        base_ms = int(datetime(2022, 11, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 1100 + trial
            rng = random.Random(seed)

            n_rows = 0 if trial == 0 else rng.randint(1, 60)
            limit = rng.randint(1, 10)
            chunk_rows = rng.randint(1, 15)

            rows: list[dict] = []
            cur_ms = base_ms
            for i in range(n_rows):
                if i > 0:
                    cur_ms += rng.choice([1, 4, 8]) * 3_600_000 + rng.randint(0, 500)
                item: dict = {
                    "symbol": "ETHUSDT",
                    "fundingTime": cur_ms,
                    "fundingRate": f"{rng.uniform(-0.003, 0.003):.8f}",
                }
                mp_mode = rng.choice(["value", "empty", "omit"])
                if mp_mode == "value":
                    item["markPrice"] = f"{rng.uniform(1000.0, 4000.0):.2f}"
                elif mp_mode == "empty":
                    item["markPrice"] = ""
                rows.append(item)

            end_ms = (cur_ms + 1000) if rows else (base_ms + 86_400_000)
            start_dt = datetime.fromtimestamp(base_ms / 1000.0, tz=timezone.utc)
            end_dt = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc)

            pages: list[tuple[int, list[dict]]] = []
            expected_raw: list[dict] = []
            idx = 0
            while idx < len(rows):
                raw_slice = rows[idx : idx + limit]
                page_cursor = int(raw_slice[-1]["fundingTime"])
                mutated: list[dict] = []
                for r in raw_slice:
                    if rng.random() < 0.25:
                        dup = dict(r)
                        dup["fundingRate"] = "0.9999"
                        mutated.append(dup)
                    mutated.append(dict(r))
                while len(mutated) > limit:
                    for pos, cand in enumerate(mutated):
                        if cand["fundingRate"] == "0.9999":
                            mutated.pop(pos)
                            break
                    else:
                        break
                shuffled = list(mutated)
                rng.shuffle(shuffled)
                expected_raw.extend(dict(r) for r in shuffled)
                pages.append((page_cursor, shuffled))
                idx += len(raw_slice)

            faults_by_call: dict[int, list[Exception]] = {}
            for call_num in range(1, max(1, len(pages)) + 1):
                if rng.random() < 0.5:
                    faults_by_call[call_num] = [_random_transient_fault(rng) for _ in range(rng.randint(1, 2))]

            dl_client = _ScriptedFakeApi(funding_pages=pages, faults_by_call=faults_by_call)
            it_client = _ScriptedFakeApi(funding_pages=pages, faults_by_call=faults_by_call)
            dl_sleeps: list[float] = []
            it_sleeps: list[float] = []

            dl_df = bfd.download_funding_rate(
                "ETHUSDT",
                start_dt,
                end_dt,
                client=dl_client,
                limit=limit,
                pause=0.0,
                max_retries=8,
                retry_backoff=0.05,
                sleep_fn=dl_sleeps.append,
            )
            chunks = list(
                bfd.iter_funding_rate(
                    "ETHUSDT",
                    start_dt,
                    end_dt,
                    client=it_client,
                    limit=limit,
                    pause=0.0,
                    chunk_rows=chunk_rows,
                    max_retries=8,
                    retry_backoff=0.05,
                    sleep_fn=it_sleeps.append,
                )
            )
            iter_df = pd.concat(chunks) if chunks else _expected_funding_rate_df([])

            assert dl_df.index.name == "date", f"[seed={seed}] funding index name={dl_df.index.name!r}"
            assert str(dl_df.index.tz) == "UTC", f"[seed={seed}] funding tz={dl_df.index.tz}"
            assert dl_df.index.is_monotonic_increasing and dl_df.index.is_unique, (
                f"[seed={seed}] funding index not monotonic unique"
            )
            assert list(dl_df.columns) == schema.funding_rate_parquet_file_columns, (
                f"[seed={seed}] funding columns={list(dl_df.columns)}"
            )
            assert dl_df["funding_rate"].dtype == np.float64 and dl_df["mark_price"].dtype == np.float64, (
                f"[seed={seed}] funding dtypes={dl_df.dtypes.to_dict()}"
            )

            expected_df = _expected_funding_rate_df(expected_raw)
            pd.testing.assert_frame_equal(dl_df, expected_df, obj=f"[seed={seed}] funding vs expected")
            pd.testing.assert_frame_equal(dl_df, iter_df, obj=f"[seed={seed}] download vs iter funding")

            # Verify fail-fast with zero sleeps on non-retryable status codes & excessive Retry-After.
            fail_mode = rng.choice(["non_retryable", "excessive_ra"])
            if fail_mode == "non_retryable":
                exc = _make_api_exc(rng.choice([400, 401, 403, 404, 418]))
            else:
                ra = rng.choice(["120.1", "3600", "+inf", "inf"])
                exc = _make_api_exc(429, headers={"Retry-After": ra})
            fail_client = _ScriptedFakeApi(faults_by_call={1: [exc]})
            ff_sleeps: list[float] = []
            with _assert_raises_seeded(BinanceAPIException, seed, f"fail-fast {fail_mode}"):
                bfd.download_funding_rate(
                    "ETHUSDT",
                    start_dt,
                    end_dt,
                    client=fail_client,
                    max_retries=5,
                    sleep_fn=ff_sleeps.append,
                )
            assert ff_sleeps == [], f"[seed={seed}] fail-fast unexpectedly slept: {ff_sleeps}"
            assert fail_client.call_idx == 1, f"[seed={seed}] fail-fast retried ({fail_client.call_idx} calls)"

    def test_monkey_get_active_usdm_symbols_perpetual_chaos(self) -> None:
        symbol_pool = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "ADAUSDT", "XRPUSDT", "DOGEUSDT"]
        for trial in range(HEAVY_TRIAL_COUNT):
            seed = 1200 + trial
            rng = random.Random(seed)

            rows: list = []
            expected_perp: set[str] = set()
            expected_all: set[str] = set()
            for sym in symbol_pool:
                status = rng.choice(["TRADING", "SETTLING", "BREAK", "CLOSE"])
                ctype = rng.choice(["PERPETUAL", "CURRENT_QUARTER", "NEXT_QUARTER", None])
                entry: dict = {"symbol": sym, "status": status}
                if ctype is not None:
                    entry["contractType"] = ctype
                rows.append(entry)
                if status == "TRADING":
                    expected_all.add(sym)
                    if ctype == "PERPETUAL":
                        expected_perp.add(sym)

            # Inject malformed/garbage rows that must be ignored safely.
            rows.extend(
                [
                    "not-a-dict",
                    123,
                    {"status": "TRADING", "contractType": "PERPETUAL"},
                    {"symbol": "", "status": "TRADING", "contractType": "PERPETUAL"},
                ]
            )
            rng.shuffle(rows)
            payload = {"symbols": rows}
            faults = {1: [_random_transient_fault(rng) for _ in range(rng.randint(0, 2))]}

            client_perp = _ScriptedFakeApi(exchange_info_payload=payload, faults_by_call=faults)
            sleeps: list[float] = []
            if expected_perp:
                got_perp = bfd.get_active_usdm_symbols(
                    client=client_perp,
                    max_retries=5,
                    retry_backoff=0.01,
                    sleep_fn=sleeps.append,
                )
                assert got_perp == expected_perp, f"[seed={seed}] got={got_perp} != expected={expected_perp}"
            else:
                with _assert_raises_seeded(
                    RuntimeError,
                    seed,
                    "get_active_usdm_symbols PERPETUAL empty",
                    match="0 TRADING symbols",
                ):
                    bfd.get_active_usdm_symbols(
                        client=client_perp,
                        max_retries=5,
                        retry_backoff=0.01,
                        sleep_fn=sleeps.append,
                    )

            client_all = _ScriptedFakeApi(exchange_info_payload=payload)
            if expected_all:
                got_all = bfd.get_active_usdm_symbols(
                    client=client_all,
                    contract_type=None,
                    max_retries=2,
                    retry_backoff=0.01,
                    sleep_fn=lambda _: None,
                )
                assert got_all == expected_all, f"[seed={seed}] contract_type=None got={got_all} != {expected_all}"
            else:
                with _assert_raises_seeded(
                    RuntimeError,
                    seed,
                    "get_active_usdm_symbols all empty",
                    match="0 TRADING symbols",
                ):
                    bfd.get_active_usdm_symbols(
                        client=client_all,
                        contract_type=None,
                        max_retries=2,
                        retry_backoff=0.01,
                        sleep_fn=lambda _: None,
                    )


# ── Invariant #2: Parquet v3 Write & DuckDB S3 Merge Chaos ───────────────────


def _build_chaos_dataset_parts(
    rng: random.Random,
    *,
    kind: str,
    sym_dir: Path,
    exchange: str,
    symbol: str,
    all_empty: bool = False,
) -> tuple[list[str], pd.DataFrame]:
    """Generate randomized v3 (and optional legacy UTC) Parquet parts and exact expected DataFrame."""
    sym_dir.mkdir(parents=True, exist_ok=True)
    part_id_pool = [0, 1, 2, 10, 99, 1000, 1700000000, 1704067200000]
    n_parts = rng.randint(2, 6)
    chosen_ids = rng.sample(part_id_pool, k=n_parts)

    base_ts = pd.Timestamp("2024-02-01T00:00:00Z")
    n_pool_dates = rng.randint(8, 28)
    date_pool = [base_ts + pd.Timedelta(minutes=i) for i in range(n_pool_dates)]

    if kind in ("spot", "spot_mixed_legacy"):
        expected_cols = list(schema.price_parquet_file_columns)
    elif kind == "usdm":
        expected_cols = list(schema.usdm_kline_parquet_file_columns)
    else:
        expected_cols = list(schema.funding_rate_parquet_file_columns)

    winning_rows: dict[pd.Timestamp, tuple[int, str, dict]] = {}

    for idx, part_id in enumerate(chosen_ids):
        fname = "part.00000.parquet" if part_id == 0 else f"part.{part_id}.parquet"
        dest = sym_dir / fname

        is_empty = all_empty or (idx == n_parts - 1 and rng.random() < 0.25 and len(chosen_ids) > 2)
        if is_empty:
            empty_idx = pd.DatetimeIndex([], tz="UTC", name="date")
            empty_df = pd.DataFrame(index=empty_idx)
            if kind in ("spot", "spot_mixed_legacy"):
                for col in schema.price_parquet_file_columns:
                    empty_df[col] = pd.Series(dtype=schema.price_parquet[col])
            elif kind == "usdm":
                for col in schema.usdm_kline_parquet_file_columns:
                    empty_df[col] = pd.Series(dtype=schema.usdm_kline_parquet[col])
            else:
                for col in schema.funding_rate_parquet_file_columns:
                    empty_df[col] = pd.Series(dtype=schema.funding_rate_parquet[col])
            write_parquet_v3_local(empty_df, dest)
            continue

        sampled_dates = sorted(rng.sample(date_pool, k=rng.randint(2, min(12, len(date_pool)))))
        records: list[dict] = []
        for ts in sampled_dates:
            yymm = ts.strftime("%y%m")
            if kind in ("spot", "spot_mixed_legacy"):
                o = round(100.0 + rng.uniform(0.0, 20.0), 4)
                c = round(o + rng.uniform(-2.0, 2.0), 4)
                row = {
                    "yymm": yymm,
                    "open": o,
                    "high": round(max(o, c) + 0.5, 4),
                    "low": round(min(o, c) - 0.5, 4),
                    "close": c,
                    "volume": round(rng.uniform(1.0, 500.0), 4),
                }
            elif kind == "usdm":
                o = round(200.0 + rng.uniform(0.0, 20.0), 4)
                c = round(o + rng.uniform(-2.0, 2.0), 4)
                v = round(rng.uniform(1.0, 500.0), 4)
                row = {
                    "yymm": yymm,
                    "open": o,
                    "high": round(max(o, c) + 0.5, 4),
                    "low": round(min(o, c) - 0.5, 4),
                    "close": c,
                    "volume": v,
                    "quote_asset_volume": round(v * c, 4),
                    "number_of_trades": int(rng.randint(1, 5000)),
                    "taker_buy_base_asset_volume": round(v * 0.5, 4),
                    "taker_buy_quote_asset_volume": round(v * c * 0.5, 4),
                }
            else:
                row = {
                    "yymm": yymm,
                    "funding_rate": round(rng.uniform(-0.002, 0.002), 8),
                    "mark_price": float("nan") if rng.random() < 0.3 else round(rng.uniform(100.0, 500.0), 2),
                }
            records.append(row)

            prev = winning_rows.get(ts)
            if prev is None or (part_id, fname) > (prev[0], prev[1]):
                winning_rows[ts] = (part_id, fname, dict(row))

        part_df = pd.DataFrame(records, index=pd.DatetimeIndex(sampled_dates, tz="UTC", name="date"))
        if kind == "spot_mixed_legacy" and rng.random() < 0.45:
            # Legacy UTC file: exchange/symbol inside file, plain string yymm, preserve_index=False.
            legacy_df = part_df.reset_index()
            legacy_df["exchange"] = exchange
            legacy_df["symbol"] = symbol
            legacy_df["yymm"] = legacy_df["yymm"].astype(str)
            pq.write_table(pa.Table.from_pandas(legacy_df, preserve_index=False), dest, compression="snappy")
        else:
            write_parquet_v3_local(part_df, dest)

    if not winning_rows:
        empty_idx = pd.DatetimeIndex([], tz="UTC", name="date")
        return expected_cols, pd.DataFrame(columns=expected_cols, index=empty_idx)

    sorted_dates = sorted(winning_rows)
    expected_records = [winning_rows[ts][2] for ts in sorted_dates]
    expected_df = pd.DataFrame(
        expected_records,
        index=pd.DatetimeIndex(sorted_dates, tz="UTC", name="date").as_unit("us"),
    )
    expected_df["yymm"] = expected_df["yymm"].astype("string[pyarrow]")
    if kind == "usdm":
        expected_df["number_of_trades"] = expected_df["number_of_trades"].astype("int64")
    return expected_cols, expected_df


class TestParquetV3WriteAndDuckDbMergeChaos:
    """Invariant #2: Parquet v3 compaction, highest-part-ID dedup, single-quote paths, and #9 staging."""

    def test_monkey_merge_parquet_s3_chaos(self, tmp_path: Path) -> None:
        raw_con = duckdb.connect()
        shared_con = _NoCloseDuckDBConnection(raw_con)
        try:
            for trial in range(HEAVY_TRIAL_COUNT):
                seed = 2000 + trial
                rng = random.Random(seed)

                kind = "spot" if trial == 0 else rng.choice(["spot", "spot_mixed_legacy", "usdm", "funding"])
                all_empty = trial == 0
                exchange = "Binance" if kind in ("spot", "spot_mixed_legacy") else "BinanceUSDM"
                price_root = "prices_v3.parquet" if exchange == "Binance" else (
                    "usdm_perp_1m_v3.parquet" if kind == "usdm" else "usdm_perp_funding_v3.parquet"
                )
                symbol = rng.choice(["BTCUSDT", "ETHUSDT", "SOLUSDT"])
                key_prefix = f"{price_root}/exchange={exchange}/symbol={symbol}/"
                sym_dir = tmp_path / f"o'brien_{trial}" / f"exchange={exchange}" / f"symbol={symbol}"

                expected_cols, expected_df = _build_chaos_dataset_parts(
                    rng,
                    kind=kind,
                    sym_dir=sym_dir,
                    exchange=exchange,
                    symbol=symbol,
                    all_empty=all_empty,
                )

                def _local_copy(bucket: str, src_key: str, dst_key: str, *, _dir=sym_dir, _kp=key_prefix, _seed=seed) -> None:
                    s3_utils.validate_symbol_scoped_keys([src_key, dst_key], expected_prefix=_kp)
                    assert dst_key == f"{_kp}part.00000.parquet", f"[seed={_seed}] bad dst_key={dst_key}"
                    src_file = _dir / Path(src_key).name
                    dst_file = _dir / Path(dst_key).name
                    dst_file.write_bytes(src_file.read_bytes())

                def _local_delete(bucket: str, keys: list[str], *, expected_prefix: str | None = None, _dir=sym_dir) -> int:
                    validated = s3_utils.validate_symbol_scoped_keys(keys, expected_prefix=expected_prefix)
                    for k in validated:
                        with contextlib.suppress(FileNotFoundError):
                            (_dir / Path(k).name).unlink()
                    return len(validated)

                with (
                    patch.object(merge_parquet_prices_s3.duckdb, "connect", return_value=shared_con),
                    patch.object(merge_parquet_prices_s3, "configure_duckdb_s3", side_effect=lambda c: c),
                    patch.object(merge_parquet_prices_s3, "get_s3_prefix", return_value=str(sym_dir)),
                    patch.object(merge_parquet_prices_s3, "get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch.object(
                        merge_parquet_prices_s3,
                        "count_parts_s3",
                        side_effect=lambda *_: len(list(sym_dir.glob("part.*.parquet"))),
                    ),
                    patch.object(
                        merge_parquet_prices_s3,
                        "list_part_keys",
                        side_effect=lambda *_a, exclude=None, _dir=sym_dir, _kp=key_prefix: [
                            f"{_kp}{p.name}" for p in sorted(_dir.glob("part.*.parquet")) if p.name != exclude
                        ],
                    ),
                    patch.object(
                        merge_parquet_prices_s3,
                        "write_parquet_to_s3",
                        side_effect=lambda df, dest: write_parquet_v3_local(df, Path(dest)),
                    ),
                    patch.object(merge_parquet_prices_s3, "copy_s3_object", side_effect=_local_copy),
                    patch.object(merge_parquet_prices_s3, "delete_s3_keys", side_effect=_local_delete),
                ):
                    result = merge_parquet_prices_s3.run_for_symbol(
                        symbol=symbol,
                        bucket="test-bucket",
                        price_root=price_root,
                        exchange=exchange,
                        no_delete_parts=False,
                    )

                if expected_df.empty:
                    assert result is False, f"[seed={seed}] expected False for 0-row merge"
                    assert not (sym_dir / "part.00000.parquet").exists(), (
                        f"[seed={seed}] part.00000.parquet should not exist on 0-row merge"
                    )
                    continue

                assert result is True, f"[seed={seed}] expected True for non-empty merge"
                remaining_parts = [p.name for p in sym_dir.glob("part.*.parquet")]
                assert remaining_parts == ["part.00000.parquet"], (
                    f"[seed={seed}] expected only part.00000.parquet, got {remaining_parts}"
                )
                assert list(sym_dir.glob(".staging.part.*.parquet")) == [], (
                    f"[seed={seed}] leftover staging file in {sym_dir}"
                )

                merged_df = _assert_v3_parquet_file(
                    sym_dir / "part.00000.parquet",
                    expected_cols,
                    seed=seed,
                    context=f"kind={kind}",
                )
                # Normalize both yymm dtypes to string[pyarrow] for exact value comparison.
                merged_cmp = merged_df.copy()
                merged_cmp["yymm"] = merged_cmp["yymm"].astype("string[pyarrow]")
                pd.testing.assert_frame_equal(
                    merged_cmp,
                    expected_df,
                    check_dtype=False,
                    obj=f"[seed={seed}] merged data mismatch ({kind})",
                )
        finally:
            raw_con.close()

    def test_monkey_remove_date_range_preserves_v3_and_dedup(self, tmp_path: Path) -> None:
        raw_con = duckdb.connect()
        try:
            for trial in range(15):
                seed = 2100 + trial
                rng = random.Random(seed)

                kind = rng.choice(["spot", "usdm", "funding"])
                exchange = "Binance" if kind == "spot" else "BinanceUSDM"
                price_root = "prices_v3.parquet" if exchange == "Binance" else (
                    "usdm_perp_1m_v3.parquet" if kind == "usdm" else "usdm_perp_funding_v3.parquet"
                )
                symbol = rng.choice(["BTCUSDT", "ETHUSDT", "SOLUSDT"])
                key_prefix = f"{price_root}/exchange={exchange}/symbol={symbol}/"
                sym_dir = tmp_path / f"o'brien_rm_{trial}" / f"exchange={exchange}" / f"symbol={symbol}"

                expected_cols, full_expected = _build_chaos_dataset_parts(
                    rng,
                    kind=kind,
                    sym_dir=sym_dir,
                    exchange=exchange,
                    symbol=symbol,
                    all_empty=False,
                )
                sentinel = sym_dir / ".write.lock"
                sentinel.write_text("active", encoding="utf-8")

                dates = list(full_expected.index)
                mode = trial % 3
                if mode == 0:
                    # 0%-match outside window
                    start_dt = (dates[0] - pd.Timedelta(days=2)).to_pydatetime()
                    end_dt = (dates[0] - pd.Timedelta(days=1)).to_pydatetime()
                elif mode == 1:
                    # Partial window
                    i0 = rng.randint(0, max(0, len(dates) - 2))
                    i1 = rng.randint(i0, len(dates) - 1)
                    start_dt = dates[i0].to_pydatetime()
                    end_dt = dates[i1].to_pydatetime()
                else:
                    # 100%-match full window
                    start_dt = dates[0].to_pydatetime()
                    end_dt = dates[-1].to_pydatetime()

                in_win = (full_expected.index >= pd.Timestamp(start_dt)) & (full_expected.index <= pd.Timestamp(end_dt))
                expected_kept = full_expected.loc[~in_win]

                def _local_copy(bucket: str, src_key: str, dst_key: str, _dir=sym_dir) -> None:
                    s3_utils.validate_symbol_scoped_keys([src_key, dst_key], expected_prefix=key_prefix)
                    shutil.copy2(_dir / Path(src_key).name, _dir / Path(dst_key).name)

                def _local_delete(bucket: str, keys: list[str], *, expected_prefix: str | None = None, _dir=sym_dir) -> int:
                    validated = s3_utils.validate_symbol_scoped_keys(keys, expected_prefix=expected_prefix)
                    for k in validated:
                        with contextlib.suppress(FileNotFoundError):
                            (_dir / Path(k).name).unlink()
                    return len(validated)

                with (
                    patch.object(remove_symbol_s3, "get_s3_prefix", return_value=str(sym_dir)),
                    patch.object(remove_symbol_s3, "get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch.object(
                        remove_symbol_s3,
                        "list_part_keys",
                        side_effect=lambda *_a, _dir=sym_dir, _kp=key_prefix: [
                            f"{_kp}{p.name}" for p in sorted(_dir.glob("part.*.parquet"))
                        ],
                    ),
                    patch.object(
                        remove_symbol_s3,
                        "write_parquet_to_s3",
                        side_effect=lambda df, dest: write_parquet_v3_local(df, Path(dest)),
                    ),
                    patch.object(remove_symbol_s3, "copy_s3_object", side_effect=_local_copy),
                    patch.object(remove_symbol_s3, "delete_s3_keys", side_effect=_local_delete),
                ):
                    summary = remove_symbol_s3.remove_date_range_for_symbol(
                        bucket="test-bucket",
                        price_root=price_root,
                        exchange=exchange,
                        symbol=symbol,
                        start_dt=start_dt,
                        end_dt=end_dt,
                        dry_run=False,
                        assume_yes=True,
                        con=raw_con,
                    )

                assert list(sym_dir.glob(".staging.part.*.parquet")) == [], (
                    f"[seed={seed}] leaked staging files: {list(sym_dir.glob('.staging.part.*.parquet'))}"
                )

                assert summary["original_rows"] == len(full_expected), f"[seed={seed}] original_rows mismatch"
                assert summary["kept_rows"] + summary["removed_rows"] == summary["original_rows"], (
                    f"[seed={seed}] kept + removed != original"
                )
                assert summary["kept_rows"] == len(expected_kept), f"[seed={seed}] kept_rows mismatch"
                assert sentinel.exists(), f"[seed={seed}] non-part sentinel file was deleted"

                remaining = sorted(sym_dir.glob("part.*.parquet"))
                if expected_kept.empty:
                    assert remaining == [], f"[seed={seed}] expected 0 remaining part files, got {remaining}"
                elif int(summary["removed_rows"]) > 0:
                    assert len(remaining) == 1, f"[seed={seed}] expected 1 rewritten part, got {remaining}"
                    kept_df = _assert_v3_parquet_file(remaining[0], expected_cols, seed=seed, context=f"rm_kind={kind}")
                    kept_cmp = kept_df.copy()
                    kept_cmp["yymm"] = kept_cmp["yymm"].astype("string[pyarrow]")
                    pd.testing.assert_frame_equal(
                        kept_cmp,
                        expected_kept,
                        check_dtype=False,
                        obj=f"[seed={seed}] rm kept data mismatch ({kind})",
                    )
        finally:
            raw_con.close()


# ── Invariant #3: FileLock Corruption & Stale-Lock Chaos ─────────────────────


class TestFileLockCorruptionAndStaleChaos:
    """Invariant #3: Corrupt/truncated/non-dict/legacy/stale/fresh FileLock handling and atomic refresh."""

    def test_monkey_file_lock_corruption_and_stale_recovery_chaos(self, tmp_path: Path) -> None:
        logger = logging.getLogger("test.monkey.filelock")
        logger.addHandler(logging.NullHandler())

        stale_payloads: list[bytes] = [
            b'{"pid": 123, "timestamp":',
            b'{"pid": 123, "timestamp": "NOT-A-DATE"}',
            b'{"timestamp": "2020-01-01T00:00:00Z"}',
            b'{"timestamp": 12345}',
            b"[]",
            b"123",
            b"null",
            b'"hello"',
            b"\xff\xfe\x00\x80{bad",
            b"",
            b"Locked at not-a-timestamp",
        ]

        for trial in range(39):
            seed = 3000 + trial
            rng = random.Random(seed)
            trial_dir = tmp_path / f"lock_trial_{trial}"
            trial_dir.mkdir(parents=True, exist_ok=True)
            lock_path = trial_dir / ".write.lock"

            mode = trial % 3
            if mode == 0:
                # Stale corrupt/non-dict/legacy/valid lock must be unlinked via fallback and acquired.
                stale_ts = (datetime.now() - timedelta(seconds=30)).strftime("%Y-%m-%d %H:%M:%S")
                candidates = [
                    *stale_payloads,
                    f"Locked at {stale_ts}".encode(),
                    json.dumps({"pid": 999, "timestamp": stale_ts}).encode("utf-8"),
                ]
                mode0_idx = trial // 3
                payload = candidates[mode0_idx] if mode0_idx < len(candidates) else rng.choice(candidates)
                lock_path.write_bytes(payload)
                old_mtime = time.time() - 30.0
                os.utime(lock_path, (old_mtime, old_mtime))

                lock = helper.FileLock(lock_path, logger, max_wait_time=5, poll_interval=0, safety_buffer=0)
                lock.acquire()
                assert lock_path.exists(), f"[seed={seed}] lock_path missing after acquire"
                data = json.loads(lock_path.read_text(encoding="utf-8"))
                assert data.get("pid") == os.getpid(), f"[seed={seed}] bad pid in acquired lock: {data}"

                for _ in range(rng.randint(0, 3)):
                    lock.refresh()
                    refreshed = json.loads(lock_path.read_text(encoding="utf-8"))
                    assert refreshed.get("pid") == os.getpid(), f"[seed={seed}] bad pid after refresh: {refreshed}"

                lock.release()
                assert not lock_path.exists(), f"[seed={seed}] lock_path still exists after release"
                assert list(trial_dir.glob("*.tmp")) == [], f"[seed={seed}] leftover .tmp files in {trial_dir}"

            elif mode == 1:
                # Fresh active lock (JSON, legacy text, or fresh corrupt file) must be preserved on TimeoutError.
                now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                fresh_choices = [
                    json.dumps({"pid": 888, "timestamp": now_str}).encode("utf-8"),
                    f"Locked at {now_str}".encode(),
                    b'{"pid": 888, "timestamp": "NOT-A-DATE"}',
                ]
                original_bytes = rng.choice(fresh_choices)
                lock_path.write_bytes(original_bytes)

                lock = helper.FileLock(lock_path, logger, max_wait_time=5, poll_interval=0, safety_buffer=0)
                time_seq = iter([1000.0, 1006.0, 1006.0])
                with (
                    patch.object(helper.time, "time", side_effect=lambda: next(time_seq, 1006.0)),
                    patch.object(helper.time, "sleep"),
                    _assert_raises_seeded(TimeoutError, seed, "active lock timeout"),
                ):
                    lock.acquire()

                assert lock_path.exists(), f"[seed={seed}] active lock was deleted on timeout"
                assert lock_path.read_bytes() == original_bytes, (
                    f"[seed={seed}] active lock bytes mutated on timeout"
                )
                assert list(trial_dir.glob("*.tmp")) == [], f"[seed={seed}] leftover .tmp files after timeout"

            else:
                # Atomic refresh failure must preserve previous lock contents and leave zero .tmp files.
                lock = helper.FileLock(lock_path, logger, max_wait_time=5, poll_interval=0, safety_buffer=0)
                lock.acquire()
                before_bytes = lock_path.read_bytes()

                with (
                    patch.object(helper.os, "replace", side_effect=OSError("simulated disk full")),
                    _assert_raises_seeded(
                        OSError,
                        seed,
                        "atomic refresh failure",
                        match="simulated disk full",
                    ),
                ):
                    lock.refresh()

                assert lock_path.read_bytes() == before_bytes, (
                    f"[seed={seed}] lock bytes corrupted after failed atomic refresh"
                )
                assert list(trial_dir.glob("*.tmp")) == [], (
                    f"[seed={seed}] leftover .tmp files after failed atomic refresh"
                )
                lock.release()


# ── Invariant #4: CLI Input & Target-Isolation Fuzzing ───────────────────────


class TestCliInputAndTargetIsolationFuzzing:
    """Invariant #4: CLI date/param/target-isolation/skip-symbols/S3-guard fuzzing across all CLIs."""

    def test_fuzzed_bad_dates_and_inverted_ranges_fail_fast(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
        malformed_dates = [
            "2026-13-01",
            "2026/02/30",
            "2026/00/01",
            "20260101",
            "not-a-date",
            "",
            "   ",
            "2026-01-01T25:00:00Z",
            "2026/01/01T00:00:00Z",
        ]
        non_major_spot_symbols = ["SOLUSDT", "ADAUSDT", "DOGEUSDT", "AVAXUSDT"]

        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 4000 + trial
            rng = random.Random(seed)
            bad_date = rng.choice(malformed_dates)
            spot_sym = rng.choice(non_major_spot_symbols)

            # 1. Spot download_price_binance (avoid BTCUSDT/ETHUSDT/LTCUSDT start_date override).
            with patch(
                "groai_fi_datastore_shared.Binance.BinanceMarketDataDownloader.catchup_price_binance"
            ) as m_spot_dl:
                with _assert_raises_seeded(SystemExit, seed, f"download_price_binance bad_date={bad_date!r}") as exc:
                    download_price_binance.run(
                        [
                            "--symbol",
                            spot_sym,
                            "--path",
                            str(tmp_path),
                            f"--start_date={bad_date}",
                        ]
                    )
                assert exc.value.code == 1, f"[seed={seed}] download_price_binance exit={exc.value.code}"
                m_spot_dl.assert_not_called()

            # 2. Spot download_price_binance_s3.
            with patch.object(download_price_binance_s3, "run_for_symbol") as m_s3_spot:
                with _assert_raises_seeded(SystemExit, seed, f"download_price_binance_s3 bad_date={bad_date!r}") as exc:
                    download_price_binance_s3.run(
                        [
                            "--symbol",
                            spot_sym,
                            "--bucket",
                            "bkt",
                            f"--start-date={bad_date}",
                        ]
                    )
                assert exc.value.code == 1, f"[seed={seed}] download_price_binance_s3 exit={exc.value.code}"
                m_s3_spot.assert_not_called()

            # 3. USD-M kline & funding CLIs: malformed and inverted YYYY/MM/DD (incl. start == end).
            d1 = datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 2000))
            d2 = d1 + timedelta(days=rng.randint(0, 365))
            inv_start = d2.strftime("%Y/%m/%d")
            inv_end = d1.strftime("%Y/%m/%d")

            for cli_run, patch_target, extra in (
                (download_usdm_binance.run, "run_for_symbol", ["--path", str(tmp_path)]),
                (download_usdm_binance_s3.run, "run_for_symbol", ["--bucket", "bkt"]),
                (download_funding_rate_binance.run, "run_for_symbol", ["--path", str(tmp_path)]),
                (download_funding_rate_binance_s3.run, "run_for_symbol", ["--bucket", "bkt"]),
            ):
                module = __import__(cli_run.__module__, fromlist=[patch_target])
                for s_arg, e_arg in ((bad_date, "2026/01/02"), ("2024/01/01", bad_date), (inv_start, inv_end)):
                    with patch.object(module, patch_target) as m_fn:
                        with _assert_raises_seeded(
                            SystemExit,
                            seed,
                            f"{cli_run.__module__} ({s_arg}..{e_arg})",
                        ) as exc:
                            cli_run(
                                [
                                    "--symbol",
                                    "BTCUSDT",
                                    *extra,
                                    f"--start-date={s_arg}",
                                    f"--end-date={e_arg}",
                                ]
                            )
                        assert exc.value.code == 1, (
                            f"[seed={seed}] {cli_run.__module__} ({s_arg}..{e_arg}) exit={exc.value.code}"
                        )
                        m_fn.assert_not_called()

            # 4. #9 remove_symbol_s3: malformed, inverted date-only (delta>=1), and inverted ISO cross-tz.
            rm_d1 = datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 1000))
            rm_d2 = rm_d1 + timedelta(days=rng.randint(1, 90))
            fmt = rng.choice(["%Y/%m/%d", "%Y-%m-%d"])

            # Cross-timezone trap: e.g. 2026-01-02T08:00:00+08:00 == 2026-01-02T00:00:00Z < 2026-01-02T01:00:00Z.
            t_later = rm_d1 + timedelta(hours=rng.randint(1, 20))
            t_earlier_utc = t_later - timedelta(seconds=rng.randint(1, 3600))
            t_earlier_p08 = (t_earlier_utc + timedelta(hours=8)).strftime("%Y-%m-%dT%H:%M:%S+08:00")

            bad_rm_pairs = [
                (bad_date, "2026/01/02"),
                ("2025/01/01", bad_date),
                (rm_d2.strftime(fmt), rm_d1.strftime(fmt)),
                (t_later.strftime("%Y-%m-%dT%H:%M:%SZ"), t_earlier_p08),
            ]
            for s_arg, e_arg in bad_rm_pairs:
                with (
                    patch.object(remove_symbol_s3, "remove_date_range_for_symbol") as m_rm_range,
                    patch.object(s3_utils, "_boto3_client") as m_boto,
                    patch.object(remove_symbol_s3.duckdb, "connect") as m_ddb,
                ):
                    with _assert_raises_seeded(
                        SystemExit,
                        seed,
                        f"remove_symbol_s3 ({s_arg}..{e_arg})",
                    ) as exc:
                        remove_symbol_s3.run(
                            [
                                "--symbol",
                                "BTCUSDT",
                                "--bucket",
                                "bkt",
                                f"--start-date={s_arg}",
                                f"--end-date={e_arg}",
                            ]
                        )
                    assert exc.value.code == 1, f"[seed={seed}] remove_symbol_s3 ({s_arg}..{e_arg}) exit={exc.value.code}"
                    m_rm_range.assert_not_called()
                    m_boto.assert_not_called()
                    m_ddb.assert_not_called()

            # Same date-only day is valid (start=00:00:00Z, end=23:59:59.999999Z) and passes validation.
            same_day = rm_d1.strftime(fmt)
            with patch.object(
                remove_symbol_s3,
                "remove_date_range_for_symbol",
                return_value={"dry_run": False, "aborted": False, "removed_rows": 1},
            ) as m_rm_ok:
                remove_symbol_s3.run(
                    [
                        "--symbol",
                        "BTCUSDT",
                        "--bucket",
                        "bkt",
                        f"--start-date={same_day}",
                        f"--end-date={same_day}",
                    ]
                )
                m_rm_ok.assert_called_once()

            # Direct helper check: start_dt > end_dt and both None raise ValueError before S3/DuckDB.
            with (
                patch.object(remove_symbol_s3, "list_part_keys") as m_lp,
                patch.object(remove_symbol_s3.duckdb, "connect") as m_ddb,
            ):
                with _assert_raises_seeded(ValueError, seed, "remove_date_range_for_symbol both None"):
                    remove_symbol_s3.remove_date_range_for_symbol(
                        "bkt", "prices_v3.parquet", "Binance", "BTCUSDT", start_dt=None, end_dt=None
                    )
                with _assert_raises_seeded(ValueError, seed, "remove_date_range_for_symbol start_dt > end_dt"):
                    remove_symbol_s3.remove_date_range_for_symbol(
                        "bkt", "prices_v3.parquet", "Binance", "BTCUSDT", start_dt=rm_d2, end_dt=rm_d1
                    )
                m_lp.assert_not_called()
                m_ddb.assert_not_called()

    def test_fuzzed_tframe_pause_chunk_rows_and_merge_threshold(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
        bad_tframes = ["3m", "5m", "15m", "1h", "4h", "1d", "1w", "1M", "1T", "2m", "bad", ""]
        unknown_tframes = ["1T", "2m", "99h", ""]
        start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)

        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 4100 + trial
            rng = random.Random(seed)
            bad_tf = rng.choice(bad_tframes)
            unknown_tf = rng.choice(unknown_tframes)
            bad_pause_str = rng.choice(["nan", "NaN", "inf", "+inf", "-inf", "-0.0001", f"-{rng.uniform(0.01, 100):.4f}"])
            bad_pause_val = float(bad_pause_str)
            bad_chunk = rng.choice([0, -1, -rng.randint(2, 10_000)])
            bad_merge = rng.choice([-1, -rng.randint(2, 1000)])

            # 1. Invalid --tframe on USD-M kline CLIs & run_for_symbol.
            for cli_mod, extra in (
                (download_usdm_binance, ["--path", str(tmp_path)]),
                (download_usdm_binance_s3, ["--bucket", "bkt"]),
            ):
                with patch.object(cli_mod, "run_for_symbol") as m_fn:
                    with _assert_raises_seeded(SystemExit, seed, f"{cli_mod.__name__} bad_tf={bad_tf!r}") as exc:
                        cli_mod.run(["--symbol", "BTCUSDT", *extra, f"--tframe={bad_tf}"])
                    assert exc.value.code == 1, f"[seed={seed}] {cli_mod.__name__} bad tframe={bad_tf!r}"
                    m_fn.assert_not_called()

            with (
                patch.object(download_usdm_binance, "iter_usdm_klines") as m_it_l,
                _assert_raises_seeded(ValueError, seed, f"download_usdm_binance.run_for_symbol bad_tf={bad_tf!r}"),
            ):
                download_usdm_binance.run_for_symbol(
                    "BTCUSDT", bad_tf, str(tmp_path / "usdm_perp_1m_v3.parquet"), start_dt
                )
            with (
                patch.object(download_usdm_binance, "iter_usdm_klines") as m_it_l2,
                _assert_raises_seeded(ValueError, seed, f"download_usdm_binance.run_for_symbol unknown_tf={unknown_tf!r}"),
            ):
                download_usdm_binance.run_for_symbol(
                    "BTCUSDT", unknown_tf, str(tmp_path / "usdm_custom.parquet"), start_dt
                )
            m_it_l.assert_not_called()
            m_it_l2.assert_not_called()

            with (
                patch.object(download_usdm_binance_s3, "count_parts_s3") as m_cp,
                patch.object(download_usdm_binance_s3, "iter_usdm_klines") as m_it_s,
                _assert_raises_seeded(ValueError, seed, f"download_usdm_binance_s3.run_for_symbol unknown_tf={unknown_tf!r}"),
            ):
                download_usdm_binance_s3.run_for_symbol(
                    "BTCUSDT", unknown_tf, "bkt", "usdm_custom.parquet", start_dt
                )
            m_cp.assert_not_called()
            m_it_s.assert_not_called()

            # 2. Invalid --pause & --chunk-rows across all 5 USD-M/funding CLIs.
            for cli_mod, extra in (
                (download_usdm_binance, ["--path", str(tmp_path)]),
                (download_usdm_binance_s3, []),
                (download_funding_rate_binance, ["--path", str(tmp_path)]),
                (download_funding_rate_binance_s3, []),
            ):
                for flag in (f"--pause={bad_pause_str}", f"--chunk-rows={bad_chunk}"):
                    with patch.object(cli_mod, "run_for_symbol") as m_fn:
                        with _assert_raises_seeded(SystemExit, seed, f"{cli_mod.__name__} {flag}") as exc:
                            cli_mod.run(["--symbol", "BTCUSDT", *extra, flag])
                        assert exc.value.code == 1, f"[seed={seed}] {cli_mod.__name__} {flag}"
                        m_fn.assert_not_called()

            for flag in (f"--pause={bad_pause_str}", f"--chunk-rows={bad_chunk}", f"--merge-threshold={bad_merge}"):
                with patch.object(auto_update_usdm_s3, "list_s3_symbols") as m_list:
                    with _assert_raises_seeded(SystemExit, seed, f"auto_update_usdm_s3 {flag}") as exc:
                        auto_update_usdm_s3.main(["--bucket", "bkt", flag])
                    assert exc.value.code == 1, f"[seed={seed}] auto_update_usdm_s3 {flag}"
                    m_list.assert_not_called()

            with patch.object(auto_update_prices_s3, "list_s3_symbols") as m_list_spot:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"auto_update_prices_s3 --merge-threshold={bad_merge}",
                ) as exc:
                    auto_update_prices_s3.main(["--bucket", "bkt", f"--merge-threshold={bad_merge}"])
                assert exc.value.code == 1, f"[seed={seed}] auto_update_prices_s3 --merge-threshold={bad_merge}"
                m_list_spot.assert_not_called()

            # Direct run_for_symbol checks for bad pause & bad chunk_rows.
            with (
                patch.object(download_usdm_binance, "iter_usdm_klines") as m_u_l,
                _assert_raises_seeded(ValueError, seed, f"download_usdm_binance.run_for_symbol pause={bad_pause_val}"),
            ):
                download_usdm_binance.run_for_symbol(
                    "BTCUSDT", "1m", str(tmp_path / "usdm_custom"), start_dt, pause=bad_pause_val
                )
            with (
                patch.object(download_funding_rate_binance_s3, "count_parts_s3") as m_f_cp,
                _assert_raises_seeded(
                    ValueError,
                    seed,
                    f"download_funding_rate_binance_s3.run_for_symbol chunk_rows={bad_chunk}",
                ),
            ):
                download_funding_rate_binance_s3.run_for_symbol(
                    "BTCUSDT", "bkt", "usdm_perp_funding_v3.parquet", start_dt, chunk_rows=bad_chunk
                )
            m_u_l.assert_not_called()
            m_f_cp.assert_not_called()

    def test_fuzzed_cross_dataset_target_isolation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("S3_BUCKET_NAME", raising=False)

        def _mutate_case(rng: random.Random, text: str) -> str:
            return "".join(ch.upper() if rng.random() < 0.5 else ch.lower() for ch in text)

        def _mutate_posix_root(rng: random.Random, leaf: str) -> str:
            mutated = _mutate_case(rng, leaf)
            prefix = rng.choice(["", "/data/", "./", "dir/sub/"])
            suffix = rng.choice(["", "/"])
            return f"{prefix}{mutated}{suffix}"

        def _mutate_norm_root(rng: random.Random, leaf: str) -> str:
            mutated = _mutate_case(rng, leaf)
            prefix = rng.choice(["", "/data/", "./", "a/b/../", "dir\\"])
            suffix = rng.choice(["", "/", "\\"])
            return f"{prefix}{mutated}{suffix}"

        non_spot_leaves = [
            "usdm_perp_1m_v3.parquet",
            "usdm_perp_funding_v3.parquet",
            "usdm_prices_v3.parquet",
            "funding_rates_v3.parquet",
        ]
        usdm_kline_forbidden = ["prices_v3.parquet", "usdm_perp_funding_v3.parquet", "funding_rates_v3.parquet"]
        usdm_funding_forbidden = ["prices_v3.parquet", "usdm_perp_1m_v3.parquet", "usdm_prices_v3.parquet"]

        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 4200 + trial
            rng = random.Random(seed)

            # 1. Spot CLIs reject BinanceUSDM or non-Spot roots.
            spot_bad_exch = _mutate_case(rng, "BinanceUSDM")
            if rng.random() < 0.5:
                spot_bad_exch = f" {spot_bad_exch} "
            spot_bad_root = _mutate_posix_root(rng, rng.choice(non_spot_leaves))
            use_bad_exch = rng.random() < 0.5
            s_exch = spot_bad_exch if use_bad_exch else "Binance"
            s_root = "prices_v3.parquet" if use_bad_exch else spot_bad_root

            with patch(
                "groai_fi_datastore_shared.Binance.BinanceMarketDataDownloader.catchup_price_binance"
            ) as m_spot:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"download_price_binance isolation ({s_exch!r}, {s_root!r})",
                ) as exc:
                    download_price_binance.run(
                        [
                            "--symbol",
                            "BTCUSDT",
                            f"--exchange={s_exch}",
                            f"--path={s_root}",
                            "--start_date",
                            "2024/01/01",
                        ]
                    )
                assert exc.value.code == 1, f"[seed={seed}] download_price_binance isolation failed"
                m_spot.assert_not_called()

            for cli_fn, target_name, extra in (
                (download_price_binance_s3.run, "run_for_symbol", ["--symbol", "BTCUSDT", "--bucket", "bkt"]),
                (auto_update_prices_s3.main, "list_s3_symbols", ["--bucket", "bkt"]),
                (backfill_fix_s3.run, "duckdb.connect", ["--bucket", "bkt", "--symbols", "BTCUSDT"]),
            ):
                mod = __import__(cli_fn.__module__, fromlist=["duckdb"])
                patch_obj = mod.duckdb if target_name == "duckdb.connect" else mod
                attr_name = "connect" if target_name == "duckdb.connect" else target_name
                flag_name = "--price-root"
                with patch.object(patch_obj, attr_name) as m_down:
                    with _assert_raises_seeded(
                        SystemExit,
                        seed,
                        f"{cli_fn.__module__} isolation ({s_exch!r}, {s_root!r})",
                    ) as exc:
                        cli_fn([*extra, f"--exchange={s_exch}", f"{flag_name}={s_root}"])
                    assert exc.value.code == 1, f"[seed={seed}] {cli_fn.__module__} isolation failed"
                    m_down.assert_not_called()

            with patch.object(auto_update_prices, "get_active_spot_symbols") as m_act:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"auto_update_prices isolation ({s_exch!r}, {s_root!r})",
                ) as exc:
                    auto_update_prices.main([f"--exchange={s_exch}", f"--path={s_root}"])
                assert exc.value.code == 1, f"[seed={seed}] auto_update_prices isolation failed"
                m_act.assert_not_called()

            with patch.object(merge_parquet_prices, "load_base_price") as m_load:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"merge_parquet_prices isolation ({s_exch!r}, {s_root!r})",
                ) as exc:
                    merge_parquet_prices.run(
                        [
                            f"--exchange={s_exch}",
                            "--symbol",
                            "BTCUSDT",
                            f"--path={s_root}",
                            "--interval_base",
                            "1m",
                        ]
                    )
                assert exc.value.code == 1, f"[seed={seed}] merge_parquet_prices isolation failed"
                m_load.assert_not_called()

            # 2. USD-M kline CLIs reject Spot exchange & forbidden roots.
            u_bad_exch = f" {_mutate_case(rng, 'Binance')} " if rng.random() < 0.5 else _mutate_case(rng, "Binance")
            u_bad_root = _mutate_norm_root(rng, rng.choice(usdm_kline_forbidden))
            use_u_exch = rng.random() < 0.5
            u_exch = u_bad_exch if use_u_exch else "BinanceUSDM"
            u_root = "usdm_perp_1m_v3.parquet" if use_u_exch else u_bad_root

            for cli_mod, extra in (
                (download_usdm_binance, ["--symbol", "BTCUSDT", f"--path={u_root}"]),
                (download_usdm_binance_s3, ["--symbol", "BTCUSDT", "--bucket", "bkt", f"--price-root={u_root}"]),
            ):
                with patch.object(cli_mod, "run_for_symbol") as m_fn:
                    with _assert_raises_seeded(
                        SystemExit,
                        seed,
                        f"{cli_mod.__name__} klines isolation ({u_exch!r}, {u_root!r})",
                    ) as exc:
                        cli_mod.run([f"--exchange={u_exch}", *extra])
                    assert exc.value.code == 1, f"[seed={seed}] {cli_mod.__name__} isolation failed"
                    m_fn.assert_not_called()

            with patch.object(auto_update_usdm_s3, "list_s3_symbols") as m_ls:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"auto_update_usdm_s3 klines isolation ({u_exch!r}, {u_root!r})",
                ) as exc:
                    auto_update_usdm_s3.main(
                        ["--bucket", "bkt", "--dataset", "klines", f"--exchange={u_exch}", f"--price-root={u_root}"]
                    )
                assert exc.value.code == 1, f"[seed={seed}] auto_update_usdm_s3 klines isolation failed"
                m_ls.assert_not_called()

            # 3. USD-M funding CLIs reject Spot exchange & forbidden roots.
            f_bad_root = _mutate_norm_root(rng, rng.choice(usdm_funding_forbidden))
            f_exch = u_bad_exch if rng.random() < 0.5 else "BinanceUSDM"
            f_root = "usdm_perp_funding_v3.parquet" if f_exch != "BinanceUSDM" else f_bad_root

            for cli_mod, flag_key, extra in (
                (download_funding_rate_binance, "--path", ["--symbol", "BTCUSDT"]),
                (download_funding_rate_binance_s3, "--funding-root", ["--symbol", "BTCUSDT", "--bucket", "bkt"]),
            ):
                with patch.object(cli_mod, "run_for_symbol") as m_fn:
                    with _assert_raises_seeded(
                        SystemExit,
                        seed,
                        f"{cli_mod.__name__} funding isolation ({f_exch!r}, {f_root!r})",
                    ) as exc:
                        cli_mod.run([f"--exchange={f_exch}", f"{flag_key}={f_root}", *extra])
                    assert exc.value.code == 1, f"[seed={seed}] {cli_mod.__name__} funding isolation failed"
                    m_fn.assert_not_called()

            with patch.object(auto_update_usdm_s3, "list_s3_symbols") as m_ls:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"auto_update_usdm_s3 funding isolation ({f_exch!r}, {f_root!r})",
                ) as exc:
                    auto_update_usdm_s3.main(
                        ["--bucket", "bkt", "--dataset", "funding", f"--exchange={f_exch}", f"--funding-root={f_root}"]
                    )
                assert exc.value.code == 1, f"[seed={seed}] auto_update_usdm_s3 funding isolation failed"
                m_ls.assert_not_called()

            # 4. auto_update_usdm_s3 --dataset all rejects colliding normalized roots.
            base_name = f"custom_{seed}.parquet"
            r1 = f"./{_mutate_case(rng, base_name)}/"
            r2 = f"x/../{_mutate_case(rng, base_name)}\\"
            with patch.object(auto_update_usdm_s3, "list_s3_symbols") as m_ls:
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"auto_update_usdm_s3 colliding roots {r1!r} vs {r2!r}",
                ) as exc:
                    auto_update_usdm_s3.main(
                        ["--bucket", "bkt", "--dataset", "all", f"--price-root={r1}", f"--funding-root={r2}"]
                    )
                assert exc.value.code == 1, f"[seed={seed}] colliding roots {r1!r} vs {r2!r} not rejected"
                m_ls.assert_not_called()

    def test_fuzzed_mixed_case_skip_symbols(self, tmp_path: Path) -> None:
        pool = ["btcUsdt", "ETHusdt", "SolUsdt", "XRPUSDT", "adaUsdt", "DOGEusdt"]

        def _flip_case(rng: random.Random, s: str) -> str:
            return "".join(c.upper() if rng.random() < 0.5 else c.lower() for c in s)

        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 4300 + trial
            rng = random.Random(seed)
            discovered = rng.sample(pool, k=rng.randint(2, len(pool)))
            to_skip = rng.sample(discovered, k=rng.randint(1, len(discovered)))
            skip_tokens = [f" {_flip_case(rng, s)} " for s in to_skip]
            skip_arg = " , " + " ,, ".join(skip_tokens) + " , "
            expected = {s for s in discovered if s.upper() not in {x.upper() for x in to_skip}}

            # 1. auto_update_prices (local)
            exch_dir = tmp_path / f"spot_skip_{trial}" / "exchange=Binance"
            for sym in discovered:
                (exch_dir / f"symbol={sym}").mkdir(parents=True, exist_ok=True)
            with (
                patch.object(auto_update_prices, "get_last_date", return_value=datetime(2024, 1, 1)),
                patch.object(auto_update_prices, "download_symbol", return_value=True) as m_dl_local,
            ):
                with _assert_raises_seeded(SystemExit, seed, "auto_update_prices skip_symbols") as exc:
                    auto_update_prices.main(
                        ["--path", str(tmp_path / f"spot_skip_{trial}"), "--include-inactive", f"--skip-symbols={skip_arg}"]
                    )
                assert exc.value.code == 0, f"[seed={seed}] auto_update_prices exit={exc.value.code}"
                got_local = {c.args[0] for c in m_dl_local.call_args_list}
                assert got_local == expected, f"[seed={seed}] local skip mismatch: {got_local} != {expected}"

            # 2. auto_update_prices_s3
            with (
                patch.object(auto_update_prices_s3, "list_s3_symbols", return_value=discovered),
                patch.object(auto_update_prices_s3, "download_symbol", return_value=1) as m_dl_s3,
                patch.object(auto_update_prices_s3, "count_parts_s3", return_value=1),
            ):
                with _assert_raises_seeded(SystemExit, seed, "auto_update_prices_s3 skip_symbols") as exc:
                    auto_update_prices_s3.main(["--bucket", "bkt", "--include-inactive", f"--skip-symbols={skip_arg}"])
                assert exc.value.code == 0, f"[seed={seed}] auto_update_prices_s3 exit={exc.value.code}"
                got_s3 = {c.kwargs["symbol"] for c in m_dl_s3.call_args_list}
                assert got_s3 == expected, f"[seed={seed}] s3 spot skip mismatch: {got_s3} != {expected}"

            # 3. auto_update_usdm_s3
            with (
                patch.object(auto_update_usdm_s3, "list_s3_symbols", return_value=discovered),
                patch.object(auto_update_usdm_s3, "download_usdm_symbol", return_value=1) as m_dl_u,
                patch.object(auto_update_usdm_s3, "download_funding_symbol", return_value=1) as m_dl_f,
                patch.object(auto_update_usdm_s3, "count_parts_s3", return_value=1),
            ):
                with _assert_raises_seeded(SystemExit, seed, "auto_update_usdm_s3 skip_symbols") as exc:
                    auto_update_usdm_s3.main(
                        ["--bucket", "bkt", "--dataset", "all", "--include-inactive", f"--skip-symbols={skip_arg}"]
                    )
                assert exc.value.code == 0, f"[seed={seed}] auto_update_usdm_s3 exit={exc.value.code}"
                got_u = {c.kwargs["symbol"] for c in m_dl_u.call_args_list}
                got_f = {c.kwargs["symbol"] for c in m_dl_f.call_args_list}
                assert got_u == expected and got_f == expected, (
                    f"[seed={seed}] usdm skip mismatch: klines={got_u}, funding={got_f}, expected={expected}"
                )

    def test_fuzzed_s3_segment_and_root_guards_on_remove_backfill_merge_list(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
        bad_segments = [
            "",
            " ",
            "../BTC",
            "a/b",
            "a\\b",
            "BTC*",
            "BTC?",
            ".",
            "..",
            "a..b",
            "BTC USDT",
            "BTC$USDT",
        ]
        bad_roots = [
            "",
            " ",
            "/leading",
            "trailing/",
            "a//b",
            "a/./b",
            "a/../b",
            "a\\b",
            "prices*",
            "prices?",
            "bad root",
        ]

        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 4400 + trial
            rng = random.Random(seed)
            bad_seg = rng.choice(bad_segments)
            bad_root = rng.choice(bad_roots)
            target_field = rng.choice(["price_root", "exchange", "symbol"])

            pr = bad_root if target_field == "price_root" else "prices_v3.parquet"
            ex = bad_seg if target_field == "exchange" else "Binance"
            sym = bad_seg if target_field == "symbol" else "BTCUSDT"

            # 1. remove_symbol_s3.run + direct helper
            with (
                patch.object(s3_utils, "_boto3_client") as m_boto,
                patch.object(remove_symbol_s3.duckdb, "connect") as m_ddb,
                patch.object(remove_symbol_s3, "delete_s3_keys") as m_del,
            ):
                with _assert_raises_seeded(SystemExit, seed, f"remove_symbol_s3.run ({pr!r}, {ex!r}, {sym!r})") as exc:
                    remove_symbol_s3.run(
                        ["--bucket", "bkt", f"--price-root={pr}", f"--exchange={ex}", f"--symbol={sym}"]
                    )
                assert exc.value.code == 1, f"[seed={seed}] remove_symbol_s3.run allowed ({pr!r}, {ex!r}, {sym!r})"
                m_boto.assert_not_called()
                m_ddb.assert_not_called()
                m_del.assert_not_called()

                with _assert_raises_seeded(
                    ValueError,
                    seed,
                    f"remove_date_range_for_symbol ({pr!r}, {ex!r}, {sym!r})",
                ):
                    remove_symbol_s3.remove_date_range_for_symbol(
                        "bkt", pr, ex, f"{sym}\x00" if target_field == "symbol" else sym,
                        start_dt=datetime(2024, 1, 1, tzinfo=timezone.utc),
                    )
                m_boto.assert_not_called()

            # 2. backfill_fix_s3.run + run_for_symbol
            with (
                patch.object(s3_utils, "_boto3_client") as m_boto,
                patch.object(backfill_fix_s3.duckdb, "connect") as m_ddb,
                patch.object(backfill_fix_s3, "list_part_keys") as m_lp,
            ):
                with _assert_raises_seeded(SystemExit, seed, f"backfill_fix_s3.run ({pr!r}, {ex!r}, {sym!r})") as exc:
                    backfill_fix_s3.run(
                        ["--bucket", "bkt", f"--price-root={pr}", f"--exchange={ex}", f"--symbols={sym}"]
                    )
                assert exc.value.code == 1, f"[seed={seed}] backfill_fix_s3.run allowed ({pr!r}, {ex!r}, {sym!r})"
                m_boto.assert_not_called()
                m_ddb.assert_not_called()
                m_lp.assert_not_called()

                mock_con = MagicMock()
                with _assert_raises_seeded(
                    ValueError,
                    seed,
                    f"backfill_fix_s3.run_for_symbol ({pr!r}, {ex!r}, {sym!r})",
                ):
                    backfill_fix_s3.run_for_symbol(sym, "bkt", pr, ex, mock_con)
                mock_con.execute.assert_not_called()
                m_lp.assert_not_called()

            # 3. merge_parquet_prices_s3.run (via sys.argv) + _run_merge
            with (
                patch.object(s3_utils, "_boto3_client") as m_boto,
                patch.object(merge_parquet_prices_s3.duckdb, "connect", return_value=MagicMock()),
                patch.object(merge_parquet_prices_s3, "configure_duckdb_s3", side_effect=lambda c: c),
                patch.object(merge_parquet_prices_s3, "count_parts_s3") as m_cp,
                patch.object(merge_parquet_prices_s3, "delete_s3_keys") as m_del,
                patch("sys.argv", ["binance-merge-parquet-s3", "--bucket", "bkt", f"--price-root={pr}", f"--exchange={ex}", f"--symbol={sym}"]),
            ):
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"merge_parquet_prices_s3.run ({pr!r}, {ex!r}, {sym!r})",
                ) as exc:
                    merge_parquet_prices_s3.run()
                assert exc.value.code == 1, f"[seed={seed}] merge_parquet_prices_s3.run allowed ({pr!r}, {ex!r}, {sym!r})"
                m_boto.assert_not_called()
                m_cp.assert_not_called()
                m_del.assert_not_called()

                mock_con = MagicMock()
                with _assert_raises_seeded(
                    ValueError,
                    seed,
                    f"merge_parquet_prices_s3._run_merge ({pr!r}, {ex!r}, {sym!r})",
                ):
                    merge_parquet_prices_s3._run_merge(mock_con, sym, "bkt", pr, ex, False)
                mock_con.execute.assert_not_called()
                m_cp.assert_not_called()

            # 4. list_symbols_s3.run (via sys.argv) when price_root or exchange invalid
            if target_field in ("price_root", "exchange"):
                with (
                    patch.object(s3_utils, "_boto3_client") as m_boto,
                    patch("sys.argv", ["binance-list-symbols-s3", "--bucket", "bkt", f"--price-root={pr}", f"--exchange={ex}"]),
                ):
                    with _assert_raises_seeded(SystemExit, seed, f"list_symbols_s3.run ({pr!r}, {ex!r})") as exc:
                        list_symbols_s3.run()
                    assert exc.value.code == 1, f"[seed={seed}] list_symbols_s3.run allowed ({pr!r}, {ex!r})"
                    m_boto.assert_not_called()

            # 5. download_price_binance_s3.run rejects bad S3 segments/root before count_parts_s3/API.
            with (
                patch.object(s3_utils, "_boto3_client") as m_boto,
                patch.object(download_price_binance_s3, "count_parts_s3") as m_cp,
                patch.object(download_price_binance_s3, "download_data_from_binance_1minute") as m_dl,
            ):
                with _assert_raises_seeded(
                    SystemExit,
                    seed,
                    f"download_price_binance_s3.run ({pr!r}, {ex!r}, {sym!r})",
                ) as exc:
                    download_price_binance_s3.run(
                        ["--bucket", "bkt", f"--price-root={pr}", f"--exchange={ex}", f"--symbol={sym}"]
                    )
                assert exc.value.code == 1, f"[seed={seed}] download_price_binance_s3.run allowed ({pr!r}, {ex!r}, {sym!r})"
                m_boto.assert_not_called()
                m_cp.assert_not_called()
                m_dl.assert_not_called()


# ── Invariant #5: S3 Batch Deletion Chaos ────────────────────────────────────


class TestS3BatchDeletionChaos:
    """Invariant #5: 1,000-key S3 delete chunking, partial errors, pagination, and symbol scoping."""

    def test_monkey_delete_s3_keys_batch_and_error_chaos(self) -> None:
        boundary_counts = [0, 1, 999, 1000, 1001, 1999, 2000, 2001, 3000, 3500]
        for trial in range(LIGHT_TRIAL_COUNT):
            seed = 5000 + trial
            rng = random.Random(seed)

            n_keys = boundary_counts[trial] if trial < len(boundary_counts) else rng.randint(0, 3800)
            root = rng.choice(["prices_v3.parquet", "env/prices_v3.parquet", "usdm_perp_1m_v3.parquet"])
            exchange = rng.choice(["Binance", "BinanceUSDM"])
            symbol = rng.choice(["BTCUSDT", "ETHUSDT", "SOLUSDT"])
            prefix = f"{root}/exchange={exchange}/symbol={symbol}/"
            keys = [f"{prefix}part.{i}.parquet" for i in range(n_keys)]

            sent_batches: list[list[str]] = []
            injected_errors = 0

            def _fake_delete_objects(*, Bucket: str, Delete: dict, _rng=rng):
                nonlocal injected_errors
                objs = [item["Key"] for item in Delete["Objects"]]
                sent_batches.append(objs)
                n_errs = 0 if _rng.random() < 0.35 else _rng.randint(0, min(len(objs), 50))
                injected_errors += n_errs
                if n_errs == 0 and _rng.random() < 0.5:
                    return {}
                err_keys = _rng.sample(objs, k=n_errs) if n_errs > 0 else []
                return {"Errors": [{"Key": k, "Message": "AccessDenied"} for k in err_keys]}

            fake_s3 = MagicMock()
            fake_s3.delete_objects.side_effect = _fake_delete_objects
            exp_prefix = prefix if rng.random() < 0.5 else None

            with patch.object(s3_utils, "_boto3_client", return_value=fake_s3) as m_boto:
                deleted = s3_utils.delete_s3_keys("test-bucket", keys, expected_prefix=exp_prefix)

            if n_keys == 0:
                assert deleted == 0, f"[seed={seed}] empty keys returned deleted={deleted}"
                m_boto.assert_not_called()
                continue

            expected_calls = math.ceil(n_keys / 1000)
            assert len(sent_batches) == expected_calls, (
                f"[seed={seed}] expected {expected_calls} batches, got {len(sent_batches)}"
            )
            for b_idx, batch in enumerate(sent_batches):
                assert 1 <= len(batch) <= 1000, f"[seed={seed}] invalid batch len={len(batch)}"
                if b_idx < expected_calls - 1:
                    assert len(batch) == 1000, f"[seed={seed}] non-final batch {b_idx} len={len(batch)} != 1000"
            flattened = [k for batch in sent_batches for k in batch]
            assert flattened == keys, f"[seed={seed}] flattened sent keys differ from input keys"
            assert deleted == n_keys - injected_errors, (
                f"[seed={seed}] deleted={deleted} != expected={n_keys - injected_errors}"
            )

    def test_monkey_delete_s3_keys_and_prefix_reject_cross_symbol_and_bad_prefixes(self) -> None:
        for trial in range(HEAVY_TRIAL_COUNT):
            seed = 5100 + trial
            rng = random.Random(seed)

            bad_kind = rng.choice(["mixed_symbols", "prefix_mismatch", "traversal", "wildcard", "ws_null", "bad_bucket"])
            if bad_kind == "mixed_symbols":
                bad_keys = [
                    "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.1.parquet",
                    "prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/part.2.parquet",
                ]
                exp_pref = None
                bucket = "test-bucket"
            elif bad_kind == "prefix_mismatch":
                bad_keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.1.parquet"]
                exp_pref = "prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/"
                bucket = "test-bucket"
            elif bad_kind == "traversal":
                bad_keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/../ETHUSDT/part.1.parquet"]
                exp_pref = None
                bucket = "test-bucket"
            elif bad_kind == "wildcard":
                bad_keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.*.parquet"]
                exp_pref = None
                bucket = "test-bucket"
            elif bad_kind == "ws_null":
                bad_keys = [rng.choice(["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/bad key.parquet", "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/bad\x00.parquet"])]
                exp_pref = None
                bucket = "test-bucket"
            else:
                bad_keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.1.parquet"]
                exp_pref = None
                bucket = rng.choice(["", " ", "bad/bucket", "bad\x00bkt"])

            with patch.object(s3_utils, "_boto3_client") as m_boto:
                with _assert_raises_seeded(ValueError, seed, f"delete_s3_keys bad_kind={bad_kind}"):
                    s3_utils.delete_s3_keys(bucket, bad_keys, expected_prefix=exp_pref)
                m_boto.assert_not_called()

                bad_prefix = rng.choice(
                    [
                        "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT",  # missing trailing /
                        "prices_v3.parquet/exchange=Binance/",  # missing symbol=
                        "prices_v3.parquet/",
                        "../prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/",
                        "prices_v3.parquet/exchange=Binance/symbol=BTC*/",
                    ]
                )
                with _assert_raises_seeded(ValueError, seed, f"delete_s3_prefix bad_prefix={bad_prefix!r}"):
                    s3_utils.delete_s3_prefix("test-bucket", bad_prefix)
                m_boto.assert_not_called()

            # Happy multi-page delete_s3_prefix with random pages and partial delete errors.
            n_total = 0 if trial == 0 else rng.randint(1, 2500)
            valid_prefix = "prices_v3.parquet/exchange=Binance/symbol=SOLUSDT/"
            all_keys = [f"{valid_prefix}part.{i}.parquet" for i in range(n_total)]
            n_pages = rng.randint(1, 5)
            pages: list[dict] = []
            if all_keys:
                chunk = max(1, math.ceil(len(all_keys) / n_pages))
                for start in range(0, len(all_keys), chunk):
                    pages.append({"Contents": [{"Key": k} for k in all_keys[start : start + chunk]]})
            else:
                pages.append({})

            injected_errs = 0

            def _fake_del_prefix(*, Bucket: str, Delete: dict, _rng=rng, _seed=seed):
                nonlocal injected_errs
                objs = [item["Key"] for item in Delete["Objects"]]
                for k in objs:
                    assert k.startswith(valid_prefix), f"[seed={_seed}] unexpected key {k}"
                errs = _rng.randint(0, min(len(objs), 20))
                injected_errs += errs
                return {"Errors": [{"Key": k, "Message": "Err"} for k in objs[:errs]]}

            fake_paginator = MagicMock()
            fake_paginator.paginate.return_value = pages
            fake_s3 = MagicMock()
            fake_s3.get_paginator.return_value = fake_paginator
            fake_s3.delete_objects.side_effect = _fake_del_prefix

            with patch.object(s3_utils, "_boto3_client", return_value=fake_s3):
                deleted = s3_utils.delete_s3_prefix("test-bucket", valid_prefix)

            assert deleted == n_total - injected_errs, (
                f"[seed={seed}] delete_s3_prefix deleted={deleted} != {n_total - injected_errs}"
            )
