"""Tests for Binance USD-M Futures klines & funding rate downloaders and CLIs."""
from __future__ import annotations

import math
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


def _make_kline(open_ms: int, close_price: str = "42050.75") -> list:
    return [
        open_ms,
        "42000.5",
        "42100.0",
        "41950.25",
        close_price,
        "12.5",
        open_ms + 59_999,
        "525634.375",
        420,
        "7.25",
        "304868.0",
        "0",
    ]


class TestDownloadUsdmKlines:
    """Seam 1: download_usdm_klines against an injected Binance client."""

    def test_single_page_happy_path_returns_extended_v3_dataframe(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_usdm_klines,
        )

        # 2024-01-01 00:00:00 UTC = 1704067200000 ms
        # 2024-01-01 00:01:00 UTC = 1704067260000 ms
        raw_klines = [
            [
                1704067200000,
                "42000.5",
                "42100.0",
                "41950.25",
                "42050.75",
                "12.5",
                1704067259999,
                "525634.375",
                420,
                "7.25",
                "304868.0",
                "0",
            ],
            [
                1704067260000,
                "42050.75",
                "42200.0",
                "42010.0",
                "42180.0",
                "8.0",
                1704067319999,
                "336960.0",
                315,
                "5.0",
                "210900.0",
                "0",
            ],
        ]
        fake_client = MagicMock()
        fake_client.futures_klines.return_value = raw_klines

        start_dt = datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc)
        end_dt = datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc)

        df = download_usdm_klines(
            symbol="BTCUSDT",
            interval="1m",
            start_dt=start_dt,
            end_dt=end_dt,
            client=fake_client,
        )

        fake_client.futures_klines.assert_called_once_with(
            symbol="BTCUSDT",
            interval="1m",
            startTime=1704067200000,
            endTime=1704067500000,
            limit=1000,
        )

        assert df.index.name == "date"
        assert isinstance(df.index, pd.DatetimeIndex)
        assert str(df.index.tz) == "UTC"
        assert list(df.index) == [
            pd.Timestamp("2024-01-01 00:00:00", tz="UTC"),
            pd.Timestamp("2024-01-01 00:01:00", tz="UTC"),
        ]

        expected_cols = [
            "yymm",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "quote_asset_volume",
            "number_of_trades",
            "taker_buy_base_asset_volume",
            "taker_buy_quote_asset_volume",
        ]
        assert list(df.columns) == expected_cols
        assert "exchange" not in df.columns
        assert "symbol" not in df.columns

        assert df["number_of_trades"].dtype == "int64"
        assert df["open"].dtype == "float64"

        row0 = df.iloc[0]
        assert row0["yymm"] == "2401"
        assert row0["open"] == 42000.5
        assert row0["high"] == 42100.0
        assert row0["low"] == 41950.25
        assert row0["close"] == 42050.75
        assert row0["volume"] == 12.5
        assert row0["quote_asset_volume"] == 525634.375
        assert int(row0["number_of_trades"]) == 420
        assert row0["taker_buy_base_asset_volume"] == 7.25
        assert row0["taker_buy_quote_asset_volume"] == 304868.0

    def test_pagination_dedup_and_sort(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_usdm_klines,
        )

        t0 = 1704067200000  # 2024-01-01 00:00:00
        t1 = t0 + 60_000
        t2 = t0 + 120_000

        # Overlapping duplicate on t1 across 2 pages (limit=2) and out-of-order in page2
        page1 = [_make_kline(t0, "99.0"), _make_kline(t1, "100.0")]
        page2 = [_make_kline(t2, "102.0"), _make_kline(t1, "101.0")]

        fake_client = MagicMock()
        fake_client.futures_klines.side_effect = [page1, page2, []]

        df = download_usdm_klines(
            symbol="ETHUSDT",
            interval="1m",
            start_dt=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            end_dt=datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc),
            client=fake_client,
            limit=2,
        )

        assert fake_client.futures_klines.call_count == 3
        assert fake_client.futures_klines.call_args_list[1].kwargs["startTime"] == t1 + 1
        assert fake_client.futures_klines.call_args_list[2].kwargs["startTime"] == t2 + 1
        assert list(df["close"]) == [99.0, 101.0, 102.0]
        assert df.index.is_monotonic_increasing

    def test_empty_batch_and_inverted_window_return_empty_shaped_df(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_usdm_klines,
        )

        fake_client = MagicMock()
        fake_client.futures_klines.return_value = []

        df_empty = download_usdm_klines(
            symbol="BTCUSDT",
            interval="1m",
            start_dt=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            end_dt=datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc),
            client=fake_client,
        )
        assert df_empty.empty
        assert df_empty.index.name == "date"
        assert str(df_empty.index.tz) == "UTC"
        assert "quote_asset_volume" in df_empty.columns

        df_inv = download_usdm_klines(
            symbol="BTCUSDT",
            interval="1m",
            start_dt=datetime(2024, 1, 2, 0, 0, tzinfo=timezone.utc),
            end_dt=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            client=fake_client,
        )
        assert df_inv.empty
        assert fake_client.futures_klines.call_count == 1  # Not called on inverted window

    def test_error_conditions_fail_fast(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_usdm_klines,
        )

        fake_client = MagicMock()
        with pytest.raises(ValueError, match="limit"):
            download_usdm_klines(
                "BTCUSDT",
                "1m",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                client=fake_client,
                limit=1501,
            )

        fake_client.futures_klines.return_value = {"code": -1121, "msg": "Invalid symbol."}
        with pytest.raises(ValueError, match="Invalid symbol"):
            download_usdm_klines(
                "BADUSDT",
                "1m",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                client=fake_client,
            )

        fake_client.futures_klines.return_value = [_make_kline(1704067100000)]  # < startTime
        with pytest.raises(RuntimeError, match="Non-monotonic"):
            download_usdm_klines(
                "BTCUSDT",
                "1m",
                datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc),
                client=fake_client,
            )

    def test_interval_to_timedelta(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            interval_to_timedelta,
        )

        assert interval_to_timedelta("1m") == timedelta(minutes=1)
        assert interval_to_timedelta("15m") == timedelta(minutes=15)
        assert interval_to_timedelta("4h") == timedelta(hours=4)
        assert interval_to_timedelta("1d") == timedelta(days=1)
        assert interval_to_timedelta("1w") == timedelta(weeks=1)
        assert interval_to_timedelta("1M") == timedelta(days=30)
        with pytest.raises(ValueError, match="Unsupported"):
            interval_to_timedelta("2y")

    def test_drops_unclosed_candles_by_default_and_can_include(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_usdm_klines,
        )

        t0 = 1704067200000  # 2024-01-01 00:00:00 UTC, close=00:00:59.999
        t1 = t0 + 60_000    # 2024-01-01 00:01:00 UTC, close=00:01:59.999
        fake_client = MagicMock()
        fake_client.futures_klines.return_value = [_make_kline(t0), _make_kline(t1)]

        start_dt = datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc)
        end_dt = datetime(2024, 1, 1, 0, 1, 30, tzinfo=timezone.utc)

        df_closed = download_usdm_klines(
            "BTCUSDT", "1m", start_dt, end_dt, client=fake_client
        )
        assert len(df_closed) == 1
        assert df_closed.index[0] == pd.Timestamp("2024-01-01 00:00:00", tz="UTC")

        df_all = download_usdm_klines(
            "BTCUSDT", "1m", start_dt, end_dt, client=fake_client, include_unclosed=True
        )
        assert len(df_all) == 2

    def test_next_kline_start_calendar_months(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            next_kline_start,
        )

        # Non-leap February (28 days) -> March 1 (never March 3)
        assert next_kline_start(datetime(2025, 2, 1, tzinfo=timezone.utc), "1M") == datetime(
            2025, 3, 1, tzinfo=timezone.utc
        )
        # Leap February (29 days) -> March 1
        assert next_kline_start(datetime(2024, 2, 1, tzinfo=timezone.utc), "1M") == datetime(
            2024, 3, 1, tzinfo=timezone.utc
        )
        # 31-day month & year boundary
        assert next_kline_start(datetime(2025, 1, 1, tzinfo=timezone.utc), "1M") == datetime(
            2025, 2, 1, tzinfo=timezone.utc
        )
        assert next_kline_start(datetime(2024, 12, 1, tzinfo=timezone.utc), "1M") == datetime(
            2025, 1, 1, tzinfo=timezone.utc
        )


class TestDownloadFundingRate:
    """Seam 2: download_funding_rate against an injected Binance client."""

    def test_single_page_happy_path_and_empty_or_missing_mark_price(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_funding_rate,
        )

        # 2020-01-01 00:00:00 UTC = 1577836800000 ms (pre-2023 rows often have "" markPrice)
        # 2020-01-01 08:00:00 UTC = 1577865600000 ms
        # 2024-01-01 00:00:00 UTC = 1704067200000 ms
        raw_rates = [
            {
                "symbol": "BTCUSDT",
                "fundingTime": 1577836800000,
                "fundingRate": "0.00010000",
                "markPrice": "",
            },
            {
                "symbol": "BTCUSDT",
                "fundingTime": 1577865600000,
                "fundingRate": "-0.00025000",
                # markPrice omitted completely
            },
            {
                "symbol": "BTCUSDT",
                "fundingTime": 1704067200000,
                "fundingRate": "0.00012500",
                "markPrice": "42100.50",
            },
        ]

        fake_client = MagicMock()
        fake_client.futures_funding_rate.return_value = raw_rates

        start_dt = datetime(2020, 1, 1, 0, 0, tzinfo=timezone.utc)
        end_dt = datetime(2024, 1, 2, 0, 0, tzinfo=timezone.utc)

        df = download_funding_rate(
            symbol="BTCUSDT",
            start_dt=start_dt,
            end_dt=end_dt,
            client=fake_client,
        )

        fake_client.futures_funding_rate.assert_called_once_with(
            symbol="BTCUSDT",
            startTime=1577836800000,
            endTime=1704153600000,
            limit=1000,
        )

        assert df.index.name == "date"
        assert isinstance(df.index, pd.DatetimeIndex)
        assert str(df.index.tz) == "UTC"
        assert list(df.columns) == ["yymm", "funding_rate", "mark_price"]
        assert "exchange" not in df.columns
        assert "symbol" not in df.columns
        assert df["funding_rate"].dtype == "float64"
        assert df["mark_price"].dtype == "float64"

        assert df.iloc[0]["yymm"] == "2001"
        assert df.iloc[0]["funding_rate"] == pytest.approx(0.0001)
        assert np.isnan(df.iloc[0]["mark_price"])
        assert df.iloc[1]["funding_rate"] == pytest.approx(-0.00025)
        assert np.isnan(df.iloc[1]["mark_price"])
        assert df.iloc[2]["yymm"] == "2401"
        assert df.iloc[2]["funding_rate"] == pytest.approx(0.000125)
        assert df.iloc[2]["mark_price"] == pytest.approx(42100.5)

    def test_pagination_non_8h_jitter_dedup_and_errors(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_funding_rate,
        )

        # Simulate 4h / 1h funding intervals with ms jitter + duplicate across pages
        t0 = 1704067200008  # 00:00:00.008 UTC
        t1 = t0 + 4 * 3600 * 1000
        t2 = t1 + 1 * 3600 * 1000

        page1 = [
            {"symbol": "SOLUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": "100.0"},
            {"symbol": "SOLUSDT", "fundingTime": t1, "fundingRate": "0.0002", "markPrice": "101.0"},
        ]
        page2 = [
            {"symbol": "SOLUSDT", "fundingTime": t1, "fundingRate": "0.00025", "markPrice": "101.5"},
            {"symbol": "SOLUSDT", "fundingTime": t2, "fundingRate": "0.0003", "markPrice": "102.0"},
        ]

        fake_client = MagicMock()
        fake_client.futures_funding_rate.side_effect = [page1, page2, []]

        df = download_funding_rate(
            symbol="SOLUSDT",
            start_dt=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            end_dt=datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc),
            client=fake_client,
            limit=2,
        )

        assert fake_client.futures_funding_rate.call_count == 3
        assert fake_client.futures_funding_rate.call_args_list[1].kwargs["startTime"] == t1 + 1
        assert fake_client.futures_funding_rate.call_args_list[2].kwargs["startTime"] == t2 + 1
        assert len(df) == 3
        assert list(df["funding_rate"]) == pytest.approx([0.0001, 0.00025, 0.0003])

        # Empty response -> empty shaped DataFrame
        fake_client.futures_funding_rate.side_effect = None
        fake_client.futures_funding_rate.return_value = []
        df_empty = download_funding_rate(
            "SOLUSDT",
            datetime(2024, 1, 1, tzinfo=timezone.utc),
            datetime(2024, 1, 2, tzinfo=timezone.utc),
            client=fake_client,
        )
        assert df_empty.empty
        assert df_empty.index.name == "date"
        assert list(df_empty.columns) == ["yymm", "funding_rate", "mark_price"]

        # Invalid limit
        with pytest.raises(ValueError, match="limit"):
            download_funding_rate(
                "SOLUSDT",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                client=fake_client,
                limit=1001,
            )

        # API error dict
        fake_client.futures_funding_rate.return_value = {"code": -1121, "msg": "Invalid symbol."}
        with pytest.raises(ValueError, match="Invalid symbol"):
            download_funding_rate(
                "BADUSDT",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                client=fake_client,
            )

        # Non-monotonic fundingTime
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "SOLUSDT", "fundingTime": 1704067100000, "fundingRate": "0.0001", "markPrice": "100.0"}
        ]
        with pytest.raises(RuntimeError, match="Non-monotonic"):
            download_funding_rate(
                "SOLUSDT",
                datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc),
                client=fake_client,
            )

        # Invalid non-empty markPrice raises ValueError
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "SOLUSDT", "fundingTime": 1704067200000, "fundingRate": "0.0001", "markPrice": "bad"}
        ]
        with pytest.raises(ValueError):
            download_funding_rate(
                "SOLUSDT",
                datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc),
                client=fake_client,
            )


def _assert_v3_parquet_file(parquet_path: Path, expected_cols: list) -> None:
    """Validate PRICE_PARQUET_V3_SPEC.md rules on a local parquet file."""
    pq_schema = pq.read_schema(parquet_path)
    names = list(pq_schema.names)

    assert "date" in names
    date_type = pq_schema.field("date").type
    assert pa.types.is_timestamp(date_type)
    assert date_type.unit == "us"
    assert str(date_type.tz) == "UTC"
    assert "date" in pq_schema.pandas_metadata.get("index_columns", [])

    assert "yymm" in names
    assert pa.types.is_dictionary(pq_schema.field("yymm").type)

    assert "exchange" not in names
    assert "symbol" not in names

    for col in expected_cols:
        assert col in names

    pf = pq.ParquetFile(parquet_path)
    assert pf.metadata.row_group(0).column(0).compression == "SNAPPY"


class TestLocalUsdmAndFundingStorage:
    """Seam 3a & 3b: Local run_for_symbol catch-up and Parquet v3 compliance."""

    def test_local_usdm_cold_start_incremental_resume_and_noop(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol,
        )

        # 2024-01-01 00:00:00 and 00:01:00 UTC
        t0 = 1704067200000
        t1 = t0 + 60_000
        t2 = t0 + 120_000

        fake_client = MagicMock()
        fake_client.futures_klines.return_value = [_make_kline(t0, "42000.0"), _make_kline(t1, "42100.0")]

        now1 = datetime(2024, 1, 1, 0, 2, tzinfo=timezone.utc)
        rows1 = run_for_symbol(
            symbol="BTCUSDT",
            tframe="1m",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=now1,
        )
        assert rows1 == 2

        symbol_dir = tmp_path / "exchange=BinanceUSDM" / "symbol=BTCUSDT"
        parts1 = sorted(symbol_dir.glob("part.*.parquet"))
        assert len(parts1) == 1
        _assert_v3_parquet_file(
            parts1[0],
            [
                "yymm",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "quote_asset_volume",
                "number_of_trades",
                "taker_buy_base_asset_volume",
                "taker_buy_quote_asset_volume",
            ],
        )

        # Incremental resume at MAX(date) + 1m = t2
        fake_client.futures_klines.reset_mock()
        fake_client.futures_klines.return_value = [_make_kline(t2, "42200.0")]
        now2 = datetime(2024, 1, 1, 0, 3, tzinfo=timezone.utc)
        rows2 = run_for_symbol(
            symbol="BTCUSDT",
            tframe="1m",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=now2,
        )
        assert rows2 == 1
        assert fake_client.futures_klines.call_args.kwargs["startTime"] == t2
        parts2 = sorted(symbol_dir.glob("part.*.parquet"))
        assert len(parts2) == 2

        # Up-to-date no-op: MAX(date)=t2 -> next=t2+1m=00:03:00 >= now2 -> 0 rows, no API call, no extra file
        fake_client.futures_klines.reset_mock()
        rows3 = run_for_symbol(
            symbol="BTCUSDT",
            tframe="1m",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=now2,
        )
        assert rows3 == 0
        fake_client.futures_klines.assert_not_called()
        assert len(list(symbol_dir.glob("part.*.parquet"))) == 2

    def test_local_funding_rate_cold_start_incremental_resume_and_noop(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run_for_symbol,
        )

        t0 = 1704067200000  # 2024-01-01 00:00:00 UTC
        t1 = t0 + 8 * 3600 * 1000  # 08:00:00 UTC
        t2 = t1 + 8 * 3600 * 1000  # 16:00:00 UTC

        fake_client = MagicMock()
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "BTCUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": ""},
            {"symbol": "BTCUSDT", "fundingTime": t1, "fundingRate": "0.0002", "markPrice": "42000.0"},
        ]

        now1 = datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc)
        rows1 = run_for_symbol(
            symbol="BTCUSDT",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=now1,
        )
        assert rows1 == 2

        symbol_dir = tmp_path / "exchange=BinanceUSDM" / "symbol=BTCUSDT"
        parts1 = sorted(symbol_dir.glob("part.*.parquet"))
        assert len(parts1) == 1
        _assert_v3_parquet_file(parts1[0], ["yymm", "funding_rate", "mark_price"])

        # Incremental resume at MAX(date) + 1ms = t1 + 1
        fake_client.futures_funding_rate.reset_mock()
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "BTCUSDT", "fundingTime": t2, "fundingRate": "-0.0001", "markPrice": "42500.0"}
        ]
        now2 = datetime(2024, 1, 1, 17, 0, tzinfo=timezone.utc)
        rows2 = run_for_symbol(
            symbol="BTCUSDT",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=now2,
        )
        assert rows2 == 1
        assert fake_client.futures_funding_rate.call_args.kwargs["startTime"] == t1 + 1
        assert len(list(symbol_dir.glob("part.*.parquet"))) == 2

        # Up-to-date no-op: now <= MAX(date) + 1ms
        fake_client.futures_funding_rate.reset_mock()
        rows3 = run_for_symbol(
            symbol="BTCUSDT",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=datetime(2024, 1, 1, 16, 0, tzinfo=timezone.utc),
        )
        assert rows3 == 0
        fake_client.futures_funding_rate.assert_not_called()
        assert len(list(symbol_dir.glob("part.*.parquet"))) == 2

    def test_local_usdm_ignores_only_unclosed_candle_without_creating_part(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol,
        )

        t0 = 1704067200000  # 2024-01-01 00:00:00 UTC, close=00:00:59.999
        fake_client = MagicMock()
        fake_client.futures_klines.return_value = [_make_kline(t0)]

        rows = run_for_symbol(
            symbol="BTCUSDT",
            tframe="1m",
            root_path=str(tmp_path),
            start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=datetime(2024, 1, 1, 0, 0, 30, tzinfo=timezone.utc),
        )
        assert rows == 0
        symbol_dir = tmp_path / "exchange=BinanceUSDM" / "symbol=BTCUSDT"
        assert list(symbol_dir.glob("part.*.parquet")) == []

    def test_local_usdm_1m_monthly_resume_does_not_skip_march(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol,
        )

        feb_ms = int(datetime(2025, 2, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        mar_ms = int(datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        feb_kline = _make_kline(feb_ms)
        feb_kline[6] = mar_ms - 1
        mar_kline = _make_kline(mar_ms)
        mar_kline[6] = int(datetime(2025, 4, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000) - 1

        fake_client = MagicMock()
        fake_client.futures_klines.return_value = [feb_kline]
        monthly_root = str(tmp_path / "monthly_1M")
        run_for_symbol(
            symbol="BTCUSDT",
            tframe="1M",
            root_path=monthly_root,
            start_date_fallback=datetime(2025, 2, 1, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=datetime(2025, 3, 5, tzinfo=timezone.utc),
        )

        fake_client.futures_klines.reset_mock()
        fake_client.futures_klines.return_value = [mar_kline]
        rows = run_for_symbol(
            symbol="BTCUSDT",
            tframe="1M",
            root_path=monthly_root,
            start_date_fallback=datetime(2025, 2, 1, tzinfo=timezone.utc),
            exchange="BinanceUSDM",
            client=fake_client,
            now=datetime(2025, 4, 5, tzinfo=timezone.utc),
        )
        assert rows == 1
        assert fake_client.futures_klines.call_args.kwargs["startTime"] == mar_ms


class TestS3UsdmAndFundingStorage:
    """Seam 3c: S3 run_for_symbol catch-up with mocked S3 boundary."""

    def _s3_write_harness(self, tmp_path: Path):
        """Redirect pq.write_table inside real write_parquet_to_s3 to local tmp_path."""
        orig_write_table = pq.write_table
        written = []

        def fake_write_table(table, path, filesystem=None, **kwargs):
            local_file = tmp_path / Path(path).name
            orig_write_table(table, local_file, **kwargs)
            written.append((path, local_file))

        return written, fake_write_table

    def test_s3_usdm_cold_start_resume_and_noop(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol,
        )

        t0 = 1704067200000
        t1 = t0 + 60_000
        t2 = t0 + 120_000

        fake_client = MagicMock()
        fake_client.futures_klines.return_value = [_make_kline(t0, "42000.0"), _make_kline(t1, "42100.0")]
        written, fake_write_table = self._s3_write_harness(tmp_path)

        s3_env = {
            "S3_ENDPOINT_URL": "https://s3.example.invalid",
            "S3_ACCESS_KEY_ID": "test-ak",
            "S3_SECRET_ACCESS_KEY": "test-sk",
        }

        with patch.dict(os.environ, s3_env), \
             patch("s3fs.S3FileSystem"), \
             patch("pyarrow.parquet.write_table", side_effect=fake_write_table), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3", return_value=0):
            rows1 = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="test-bucket",
                price_root="usdm_perp_1m_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 0, 2, tzinfo=timezone.utc),
            )

        assert rows1 == 2
        assert len(written) == 1
        assert written[0][0].startswith(
            "test-bucket/usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part."
        )
        _assert_v3_parquet_file(
            written[0][1],
            [
                "yymm",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "quote_asset_volume",
                "number_of_trades",
                "taker_buy_base_asset_volume",
                "taker_buy_quote_asset_volume",
            ],
        )

        # Resume from existing_max = t1 -> start at t2
        fake_client.futures_klines.reset_mock()
        fake_client.futures_klines.return_value = [_make_kline(t2, "42200.0")]
        existing_max = datetime(2024, 1, 1, 0, 1, tzinfo=timezone.utc)
        with patch.dict(os.environ, s3_env), \
             patch("s3fs.S3FileSystem"), \
             patch("pyarrow.parquet.write_table", side_effect=fake_write_table), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3", return_value=1), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.get_max_date_s3", return_value=existing_max):
            rows2 = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="test-bucket",
                price_root="usdm_perp_1m_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 0, 3, tzinfo=timezone.utc),
            )

        assert rows2 == 1
        assert fake_client.futures_klines.call_args.kwargs["startTime"] == t2

        # Up-to-date no-op
        fake_client.futures_klines.reset_mock()
        with patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3", return_value=2), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.get_max_date_s3", return_value=datetime(2024, 1, 1, 0, 2, tzinfo=timezone.utc)):
            rows3 = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="test-bucket",
                price_root="usdm_perp_1m_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 0, 3, tzinfo=timezone.utc),
            )
        assert rows3 == 0
        fake_client.futures_klines.assert_not_called()

    def test_s3_funding_rate_cold_start_resume_and_noop(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol,
        )

        t0 = 1704067200000
        t1 = t0 + 8 * 3600 * 1000
        t2 = t1 + 8 * 3600 * 1000

        fake_client = MagicMock()
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "BTCUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": ""},
            {"symbol": "BTCUSDT", "fundingTime": t1, "fundingRate": "0.0002", "markPrice": "42000.0"},
        ]
        written, fake_write_table = self._s3_write_harness(tmp_path)

        s3_env = {
            "S3_ENDPOINT_URL": "https://s3.example.invalid",
            "S3_ACCESS_KEY_ID": "test-ak",
            "S3_SECRET_ACCESS_KEY": "test-sk",
        }

        with patch.dict(os.environ, s3_env), \
             patch("s3fs.S3FileSystem"), \
             patch("pyarrow.parquet.write_table", side_effect=fake_write_table), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3", return_value=0):
            rows1 = run_for_symbol(
                symbol="BTCUSDT",
                bucket="test-bucket",
                funding_root="usdm_perp_funding_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc),
            )

        assert rows1 == 2
        assert len(written) == 1
        assert written[0][0].startswith(
            "test-bucket/usdm_perp_funding_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part."
        )
        _assert_v3_parquet_file(written[0][1], ["yymm", "funding_rate", "mark_price"])

        # Resume from existing_max = t1 -> start at t1 + 1ms
        fake_client.futures_funding_rate.reset_mock()
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "BTCUSDT", "fundingTime": t2, "fundingRate": "-0.0001", "markPrice": "42500.0"}
        ]
        existing_max = datetime(2024, 1, 1, 8, 0, tzinfo=timezone.utc)
        with patch.dict(os.environ, s3_env), \
             patch("s3fs.S3FileSystem"), \
             patch("pyarrow.parquet.write_table", side_effect=fake_write_table), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3", return_value=1), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3", return_value=existing_max):
            rows2 = run_for_symbol(
                symbol="BTCUSDT",
                bucket="test-bucket",
                funding_root="usdm_perp_funding_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 17, 0, tzinfo=timezone.utc),
            )

        assert rows2 == 1
        assert fake_client.futures_funding_rate.call_args.kwargs["startTime"] == t1 + 1

        # Up-to-date no-op
        fake_client.futures_funding_rate.reset_mock()
        with patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3", return_value=2), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3", return_value=datetime(2024, 1, 1, 16, 0, tzinfo=timezone.utc)):
            rows3 = run_for_symbol(
                symbol="BTCUSDT",
                bucket="test-bucket",
                funding_root="usdm_perp_funding_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 16, 0, tzinfo=timezone.utc),
            )
        assert rows3 == 0
        fake_client.futures_funding_rate.assert_not_called()

    def test_s3_fails_fast_when_parts_exist_or_count_errors(self):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol as run_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol as run_usdm_s3,
        )

        fake_client = MagicMock()

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3",
                side_effect=RuntimeError("S3 503"),
            ),
            pytest.raises(RuntimeError, match="S3 503"),
        ):
            run_usdm_s3(
                "BTCUSDT", "1m", "bkt", "usdm_perp_1m_v3.parquet",
                datetime(2024, 1, 1, tzinfo=timezone.utc), client=fake_client,
            )

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3",
                side_effect=RuntimeError("S3 503"),
            ),
            pytest.raises(RuntimeError, match="S3 503"),
        ):
            run_funding_s3(
                "BTCUSDT", "bkt", "usdm_perp_funding_v3.parquet",
                datetime(2024, 1, 1, tzinfo=timezone.utc), client=fake_client,
            )

        bad_con = MagicMock()
        bad_con.execute.side_effect = RuntimeError("HTTP 503 reading parquet")
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3", return_value=3),
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect"),
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3", return_value=bad_con),
        ):
            with pytest.raises(RuntimeError, match="HTTP 503"):
                run_usdm_s3(
                    "BTCUSDT", "1m", "bkt", "usdm_perp_1m_v3.parquet",
                    datetime(2024, 1, 1, tzinfo=timezone.utc), client=fake_client,
                )
            bad_con.close.assert_called_once()

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect"),
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3", return_value=MagicMock()),
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3", return_value=None),
            pytest.raises(RuntimeError, match="refusing cold-start fallback"),
        ):
            run_funding_s3(
                "BTCUSDT", "bkt", "usdm_perp_funding_v3.parquet",
                datetime(2024, 1, 1, tzinfo=timezone.utc), client=fake_client,
            )

        fake_client.futures_klines.assert_not_called()
        fake_client.futures_funding_rate.assert_not_called()

    def test_write_parquet_to_s3_rejects_naive_datetime_index(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import write_parquet_to_s3

        naive_dates = pd.date_range("2024-01-01", periods=2, freq="1min")
        df = pd.DataFrame(
            {"yymm": ["2401", "2401"], "open": [1.0, 2.0]},
            index=pd.Index(naive_dates, name="date"),
        )
        with pytest.raises(AssertionError, match="timezone-aware"):
            write_parquet_to_s3(df, "s3://bkt/p/part.1.parquet")


class TestRetryAndChunking:
    """Rate-limit retry/backoff and chunked checkpoint persistence."""

    def test_retry_on_429_with_retry_after_5xx_and_network_error(self):
        from binance.exceptions import BinanceAPIException, BinanceRequestException

        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_usdm_klines,
        )

        t0 = 1704067200000
        err_429 = BinanceAPIException(
            SimpleNamespace(headers={"Retry-After": "3"}, request=None),
            429,
            '{"code": -1003, "msg": "Too many requests"}',
        )
        err_503 = BinanceAPIException(
            SimpleNamespace(headers={}, request=None),
            503,
            '{"code": -1000, "msg": "Service unavailable"}',
        )
        err_req = BinanceRequestException("temporary timeout")

        fake_client = MagicMock()
        fake_client.futures_klines.side_effect = [err_429, err_503, err_req, [_make_kline(t0)]]

        sleeps = []
        df = download_usdm_klines(
            "BTCUSDT",
            "1m",
            datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
            datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc),
            client=fake_client,
            retry_backoff=0.5,
            sleep_fn=sleeps.append,
        )
        assert len(df) == 1
        assert sleeps == [3.0, 1.0, 2.0]

    def test_fail_fast_on_non_retryable_400_and_exhausted_retries(self):
        from binance.exceptions import BinanceAPIException

        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_funding_rate,
        )

        err_400 = BinanceAPIException(
            SimpleNamespace(headers={}, request=None),
            400,
            '{"code": -1121, "msg": "Invalid symbol."}',
        )
        fake_client = MagicMock()
        fake_client.futures_funding_rate.side_effect = err_400
        sleeps = []

        with pytest.raises(BinanceAPIException):
            download_funding_rate(
                "BADUSDT",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                client=fake_client,
                sleep_fn=sleeps.append,
            )
        assert fake_client.futures_funding_rate.call_count == 1
        assert sleeps == []

        err_500 = BinanceAPIException(
            SimpleNamespace(headers={}, request=None),
            500,
            '{"code": -1000, "msg": "Internal error"}',
        )
        fake_client.futures_funding_rate.reset_mock()
        fake_client.futures_funding_rate.side_effect = [err_500, err_500, err_500]
        with pytest.raises(BinanceAPIException):
            download_funding_rate(
                "BTCUSDT",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                client=fake_client,
                max_retries=2,
                retry_backoff=0.25,
                sleep_fn=sleeps.append,
            )
        assert fake_client.futures_funding_rate.call_count == 3
        assert sleeps == [0.25, 0.5]

    def test_fail_fast_on_418_ban_and_excessive_retry_after_and_ping_false(self):
        from binance.exceptions import BinanceAPIException

        from groai_fi_datastore_shared.Binance import BinanceFuturesDownloader
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _get_client,
            download_usdm_klines,
        )

        # HTTP 418 (IP ban) must fail fast without retrying
        err_418 = BinanceAPIException(
            SimpleNamespace(headers={}, request=None),
            418,
            '{"code": -1003, "msg": "IP banned"}',
        )
        fake_client = MagicMock()
        fake_client.futures_klines.side_effect = err_418
        sleeps = []
        with pytest.raises(BinanceAPIException):
            download_usdm_klines(
                "BTCUSDT",
                "1m",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc),
                client=fake_client,
                sleep_fn=sleeps.append,
            )
        assert fake_client.futures_klines.call_count == 1
        assert sleeps == []

        # Retry-After > max_retry_after (120s) must fail fast instead of sleeping indefinitely
        err_429_long = BinanceAPIException(
            SimpleNamespace(headers={"Retry-After": "3600"}, request=None),
            429,
            '{"code": -1003, "msg": "Banned for 1h"}',
        )
        fake_client.futures_klines.reset_mock()
        fake_client.futures_klines.side_effect = err_429_long
        with pytest.raises(BinanceAPIException):
            download_usdm_klines(
                "BTCUSDT",
                "1m",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc),
                client=fake_client,
                sleep_fn=sleeps.append,
            )
        assert fake_client.futures_klines.call_count == 1
        assert sleeps == []

        # _get_client must pass ping=False to avoid unretried Spot /api/v3/ping
        prev_client = BinanceFuturesDownloader._client
        BinanceFuturesDownloader._client = None
        try:
            with patch("groai_fi_datastore_shared.Binance.BinanceFuturesDownloader.BinanceAPI") as mock_api:
                _get_client()
                mock_api.assert_called_once()
                assert mock_api.call_args.kwargs.get("ping") is False
        finally:
            BinanceFuturesDownloader._client = prev_client

    def test_retry_after_handles_nan_and_inf_headers(self):
        from binance.exceptions import BinanceAPIException

        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _call_with_retry,
            _is_retryable_error,
        )

        def make_429(retry_after_val):
            return BinanceAPIException(
                SimpleNamespace(headers={"Retry-After": retry_after_val}, request=None),
                429,
                '{"code": -1003, "msg": "Too many requests"}',
            )

        assert _is_retryable_error(make_429("nan")) == (True, None)
        assert _is_retryable_error(make_429("NaN")) == (True, None)
        assert _is_retryable_error(make_429("abc")) == (True, None)

        retryable_inf, ra_inf = _is_retryable_error(make_429("+inf"))
        assert retryable_inf is True
        assert ra_inf is not None and math.isinf(ra_inf) and ra_inf > 0

        assert _is_retryable_error(make_429("-inf")) == (True, 0.0)
        assert _is_retryable_error(make_429("-5")) == (True, 0.0)
        assert _is_retryable_error(make_429("0")) == (True, 0.0)
        assert _is_retryable_error(make_429(0)) == (True, 0.0)

        sleeps: list[float] = []
        fn = MagicMock(side_effect=[make_429("nan"), make_429("NaN"), "ok"])
        result = _call_with_retry(
            fn,
            max_retries=2,
            retry_backoff=0.5,
            sleep_fn=sleeps.append,
        )
        assert result == "ok"
        assert sleeps == [0.5, 1.0]

        sleeps.clear()
        fn_inf = MagicMock(side_effect=make_429("+inf"))
        with pytest.raises(BinanceAPIException):
            _call_with_retry(
                fn_inf,
                max_retries=3,
                retry_backoff=0.5,
                max_retry_after=120.0,
                sleep_fn=sleeps.append,
            )
        assert fn_inf.call_count == 1
        assert sleeps == []

        sleeps.clear()
        fn_neg = MagicMock(side_effect=[make_429("-inf"), make_429("-5"), "ok"])
        result_neg = _call_with_retry(
            fn_neg,
            max_retries=2,
            retry_backoff=0.5,
            sleep_fn=sleeps.append,
        )
        assert result_neg == "ok"
        assert sleeps == [0.5, 1.0]

    def test_local_chunked_writes_preserve_progress_on_later_failure(self, tmp_path):
        from binance.exceptions import BinanceAPIException

        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            get_max_date_local,
        )
        from groai_fi_datastore_shared.Binance.helper import FileLock

        t0 = 1704067200000
        page1 = [_make_kline(t0), _make_kline(t0 + 60_000)]
        page2 = [_make_kline(t0 + 120_000), _make_kline(t0 + 180_000)]
        err_400 = BinanceAPIException(
            SimpleNamespace(headers={}, request=None),
            400,
            '{"code": -1000, "msg": "Stop on page 3"}',
        )
        fake_client = MagicMock()
        fake_client.futures_klines.side_effect = [page1, page2, err_400]

        with (
            patch.object(FileLock, "refresh", wraps=FileLock.refresh, autospec=True) as mock_refresh,
            pytest.raises(BinanceAPIException),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                root_path=str(tmp_path),
                start_date_fallback=datetime(2024, 1, 1, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 0, 10, tzinfo=timezone.utc),
                chunk_rows=2,
                limit=2,
                max_retries=0,
            )

        assert mock_refresh.call_count == 2
        symbol_dir = tmp_path / "exchange=BinanceUSDM" / "symbol=BTCUSDT"
        parts = sorted(symbol_dir.glob("part.*.parquet"))
        assert len(parts) == 2
        combined = pd.concat([pq.read_table(p).to_pandas() for p in parts])
        assert len(combined) == 4
        assert combined.index.is_unique
        assert get_max_date_local(symbol_dir) == datetime(2024, 1, 1, 0, 3, tzinfo=timezone.utc)

    def test_s3_chunked_uploads_strictly_increasing_part_names(self):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol,
        )

        t0 = 1704067200000
        page1 = [
            {"symbol": "BTCUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": "42000"},
            {"symbol": "BTCUSDT", "fundingTime": t0 + 3600_000, "fundingRate": "0.0002", "markPrice": "42100"},
        ]
        page2 = [
            {"symbol": "BTCUSDT", "fundingTime": t0 + 7200_000, "fundingRate": "0.0003", "markPrice": "42200"},
        ]
        fake_client = MagicMock()
        fake_client.futures_funding_rate.side_effect = [page1, page2]
        uploaded_paths = []

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3", return_value=0),
            patch(
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.write_parquet_to_s3",
                side_effect=lambda df, p: uploaded_paths.append((len(df), p)),
            ),
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.time.time", return_value=1704067200.0),
        ):
            total = run_for_symbol(
                symbol="BTCUSDT",
                bucket="bkt",
                funding_root="usdm_perp_funding_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, tzinfo=timezone.utc),
                client=fake_client,
                now=datetime(2024, 1, 1, 5, 0, tzinfo=timezone.utc),
                chunk_rows=2,
                limit=2,
            )

        assert total == 3
        assert len(uploaded_paths) == 2
        assert uploaded_paths[0][1].endswith("part.1704067200000.parquet")
        assert uploaded_paths[1][1].endswith("part.1704067200001.parquet")


class TestMergeParquetS3SchemaPreservation:
    """Bug #6: merge_parquet_prices_s3 preserves Spot, USD-M, and funding schemas."""

    def _run_local_merge(self, symbol_dir: Path, symbol: str, exchange: str) -> bool:
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        expected_prefix = f"ignored/exchange={exchange}/symbol={symbol}/"

        def fake_list_part_keys(bucket, price_root, ex, sym, exclude=None):
            return [
                str(p)
                for p in sorted(symbol_dir.glob("part.*.parquet"))
                if p.name != exclude
            ]

        def fake_copy(bucket, src_key, dst_key):
            assert src_key.startswith(expected_prefix)
            assert dst_key.startswith(expected_prefix)
            shutil.copy2(symbol_dir / Path(src_key).name, symbol_dir / Path(dst_key).name)

        def fake_delete(bucket, keys, expected_prefix=None):
            if expected_prefix is not None:
                assert expected_prefix == f"ignored/exchange={exchange}/symbol={symbol}/"
            for k in keys:
                (symbol_dir / Path(k).name).unlink()
            return len(keys)

        with patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", side_effect=lambda b, pr, ex, sym: len(list(symbol_dir.glob("part.*.parquet")))), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(symbol_dir)), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(symbol_dir / "part.*.parquet")), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", side_effect=fake_list_part_keys), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object", side_effect=fake_copy), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", side_effect=fake_delete), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=lambda df, p: write_parquet_v3_local(df, Path(p))):
            ok = run_for_symbol(
                symbol=symbol,
                bucket="local-mock",
                price_root="ignored",
                exchange=exchange,
            )
            assert list(symbol_dir.glob(".staging.part.*.parquet")) == []
            return ok

    def test_merge_preserves_usdm_extended_columns(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        df1 = _shape_usdm_klines_df([_make_kline(t0, "100.0"), _make_kline(t0 + 60_000, "101.0")])
        df2 = _shape_usdm_klines_df([_make_kline(t0 + 120_000, "102.0")])
        write_parquet_v3_local(df1, tmp_path / "part.1.parquet")
        write_parquet_v3_local(df2, tmp_path / "part.2.parquet")

        assert self._run_local_merge(tmp_path, "BTCUSDT", "BinanceUSDM") is True
        parts = list(tmp_path.glob("part.*.parquet"))
        assert [p.name for p in parts] == ["part.00000.parquet"]
        _assert_v3_parquet_file(
            parts[0],
            [
                "yymm",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "quote_asset_volume",
                "number_of_trades",
                "taker_buy_base_asset_volume",
                "taker_buy_quote_asset_volume",
            ],
        )
        merged = pq.read_table(parts[0]).to_pandas()
        assert len(merged) == 3
        assert merged["number_of_trades"].dtype == "int64"
        assert list(merged["close"]) == [100.0, 101.0, 102.0]

    def test_merge_preserves_funding_rate_columns(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_funding_rate_df,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        df1 = _shape_funding_rate_df([
            {"symbol": "BTCUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": ""}
        ])
        df2 = _shape_funding_rate_df([
            {"symbol": "BTCUSDT", "fundingTime": t0 + 28800_000, "fundingRate": "-0.0002", "markPrice": "42000.0"}
        ])
        write_parquet_v3_local(df1, tmp_path / "part.1.parquet")
        write_parquet_v3_local(df2, tmp_path / "part.2.parquet")

        assert self._run_local_merge(tmp_path, "BTCUSDT", "BinanceUSDM") is True
        parts = list(tmp_path.glob("part.*.parquet"))
        assert [p.name for p in parts] == ["part.00000.parquet"]
        _assert_v3_parquet_file(parts[0], ["yymm", "funding_rate", "mark_price"])
        merged = pq.read_table(parts[0]).to_pandas()
        assert len(merged) == 2
        assert np.isnan(merged.iloc[0]["mark_price"])
        assert merged.iloc[1]["mark_price"] == pytest.approx(42000.0)

    def test_merge_strips_legacy_hive_columns_on_spot(self, tmp_path):
        dates1 = pd.date_range("2024-01-01", periods=2, freq="1min", tz="UTC")
        dates2 = pd.date_range("2024-01-01 00:02", periods=1, freq="1min", tz="UTC")
        df1 = pd.DataFrame({
            "date": dates1, "yymm": ["2401", "2401"],
            "open": [1.0, 2.0], "high": [1.5, 2.5], "low": [0.5, 1.5],
            "close": [1.2, 2.2], "volume": [10.0, 20.0],
            "exchange": ["Binance", "Binance"], "symbol": ["BTCUSDT", "BTCUSDT"],
        })
        df2 = pd.DataFrame({
            "date": dates2, "yymm": ["2401"],
            "open": [3.0], "high": [3.5], "low": [2.5],
            "close": [3.2], "volume": [30.0],
            "exchange": ["Binance"], "symbol": ["BTCUSDT"],
        })
        pq.write_table(pa.Table.from_pandas(df1, preserve_index=False), tmp_path / "part.1.parquet")
        pq.write_table(pa.Table.from_pandas(df2, preserve_index=False), tmp_path / "part.2.parquet")

        assert self._run_local_merge(tmp_path, "BTCUSDT", "Binance") is True
        merged_file = tmp_path / "part.00000.parquet"
        _assert_v3_parquet_file(merged_file, ["yymm", "open", "high", "low", "close", "volume"])
        assert pq.read_table(merged_file).num_rows == 3

    def test_merge_deduplicates_overlapping_timestamps_without_corrupting(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        # 2 parts with 4 total rows but 1 overlapping date (t0 + 60_000) -> 3 unique dates
        df1 = _shape_usdm_klines_df([_make_kline(t0, "100.0"), _make_kline(t0 + 60_000, "101.0")])
        df2 = _shape_usdm_klines_df([_make_kline(t0 + 60_000, "101.5"), _make_kline(t0 + 120_000, "102.0")])
        write_parquet_v3_local(df1, tmp_path / "part.1.parquet")
        write_parquet_v3_local(df2, tmp_path / "part.2.parquet")

        assert self._run_local_merge(tmp_path, "BTCUSDT", "BinanceUSDM") is True
        parts = list(tmp_path.glob("part.*.parquet"))
        assert [p.name for p in parts] == ["part.00000.parquet"]
        merged = pq.read_table(parts[0]).to_pandas()
        assert len(merged) == 3
        assert list(merged["close"]) == [100.0, 101.5, 102.0]

    def test_merge_deduplication_prefers_numeric_part_id_over_lexicographic(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "100.0")]), tmp_path / "part.00000.parquet")
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "101.0")]), tmp_path / "part.2.parquet")
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "102.0")]), tmp_path / "part.10.parquet")

        assert self._run_local_merge(tmp_path, "BTCUSDT", "BinanceUSDM") is True
        parts = list(tmp_path.glob("part.*.parquet"))
        assert [p.name for p in parts] == ["part.00000.parquet"]
        merged = pq.read_table(parts[0]).to_pandas()
        assert len(merged) == 1
        assert list(merged["close"]) == [102.0]

    def test_merge_mixed_legacy_and_v3_parts_with_overlap(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        # part.00000.parquet has legacy exchange/symbol columns; part.1.parquet is v3 (no Hive cols)
        dates_leg = pd.date_range("2024-01-01", periods=2, freq="1min", tz="UTC")
        df_leg = pd.DataFrame({
            "date": dates_leg,
            "yymm": ["2401", "2401"],
            "open": [1.0, 2.0],
            "high": [1.5, 2.5],
            "low": [0.5, 1.5],
            "close": [1.2, 2.2],
            "volume": [10.0, 20.0],
            "exchange": ["Binance", "Binance"],
            "symbol": ["BTCUSDT", "BTCUSDT"],
        })
        pq.write_table(pa.Table.from_pandas(df_leg, preserve_index=False), tmp_path / "part.00000.parquet")

        dates_v3 = pd.date_range("2024-01-01 00:01", periods=2, freq="1min", tz="UTC")
        df_v3 = pd.DataFrame(
            {
                "yymm": ["2401", "2401"],
                "open": [2.0, 3.0],
                "high": [2.5, 3.5],
                "low": [1.5, 2.5],
                "close": [2.2, 3.2],
                "volume": [20.0, 30.0],
            },
            index=pd.Index(dates_v3, name="date"),
        )
        write_parquet_v3_local(df_v3, tmp_path / "part.1.parquet")

        assert self._run_local_merge(tmp_path, "BTCUSDT", "Binance") is True
        parts = list(tmp_path.glob("part.*.parquet"))
        assert [p.name for p in parts] == ["part.00000.parquet"]
        _assert_v3_parquet_file(parts[0], ["yymm", "open", "high", "low", "close", "volume"])
        assert pq.read_table(parts[0]).num_rows == 3

    def test_merge_aborts_before_write_on_pre_write_count_mismatch(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0)]), tmp_path / "part.00000.parquet")
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0 + 60_000)]), tmp_path / "part.1.parquet")
        orig_bytes = (tmp_path / "part.00000.parquet").read_bytes()

        mock_write = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[str(tmp_path / "part.1.parquet")]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_rows_s3", return_value=999),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", mock_write),
            pytest.raises(RuntimeError, match="before write"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM")

        mock_write.assert_not_called()
        assert (tmp_path / "part.00000.parquet").read_bytes() == orig_bytes
        assert (tmp_path / "part.1.parquet").exists()

    def test_count_rows_s3_raise_on_error_behavior(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.s3_utils import count_rows_s3

        con = duckdb.connect()
        try:
            assert count_rows_s3(con, "/nonexistent/path/*.parquet") == 0
            with pytest.raises(duckdb.Error):
                count_rows_s3(con, "/nonexistent/path/*.parquet", raise_on_error=True)
        finally:
            con.close()

    def test_merge_returns_false_when_no_parts_and_raises_on_read_error(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )

        # Genuine empty prefix -> returns False without querying DuckDB
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=0),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_rows_s3") as mock_count_rows,
        ):
            assert run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM") is False
            mock_count_rows.assert_not_called()

        # Parts exist, but S3/Parquet read fails -> must raise instead of returning False
        (tmp_path / "part.1.parquet").write_bytes(b"corrupt-not-parquet")
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=1),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            pytest.raises(Exception),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM")

        # Simulated transient S3 error (e.g. 503) in count_rows_s3 -> must propagate
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=1),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_rows_s3", side_effect=OSError("S3 503 SlowDown")),
            pytest.raises(OSError, match="S3 503"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM")

    def test_merge_post_write_count_mismatch_raises_and_keeps_old_parts(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        part1 = tmp_path / "part.1.parquet"
        part2 = tmp_path / "part.2.parquet"
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "100.0")]), part1)
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0 + 60_000, "101.0")]), part2)

        def fake_copy(_bucket, src_key, dst_key):
            shutil.copy2(tmp_path / Path(src_key).name, tmp_path / Path(dst_key).name)

        mock_delete = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[str(part1), str(part2)]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=lambda df, p: write_parquet_v3_local(df, Path(p))),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object", side_effect=fake_copy),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_rows_s3", side_effect=[2, 1]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", mock_delete),
            pytest.raises(RuntimeError, match="validation FAILED"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM")

        # Only best-effort staging cleanup may be attempted; old part keys must never be deleted.
        for call in mock_delete.call_args_list:
            deleted_keys = call.args[1]
            assert all(Path(k).name.startswith(".staging.part.") for k in deleted_keys)
        assert part1.exists()
        assert part2.exists()

    def test_merge_no_delete_parts_writes_merged_and_skips_deletion(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        part1 = tmp_path / "part.1.parquet"
        part2 = tmp_path / "part.2.parquet"
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "100.0")]), part1)
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0 + 60_000, "101.0")]), part2)

        def fake_copy(_bucket, src_key, dst_key):
            shutil.copy2(tmp_path / Path(src_key).name, tmp_path / Path(dst_key).name)

        deleted_batches = []

        def fake_delete(_bucket, keys, expected_prefix=None):
            deleted_batches.append((list(keys), expected_prefix))
            for k in keys:
                (tmp_path / Path(k).name).unlink(missing_ok=True)
            return len(keys)

        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[str(part1), str(part2)]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=lambda df, p: write_parquet_v3_local(df, Path(p))),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object", side_effect=fake_copy),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", side_effect=fake_delete),
        ):
            ok = run_for_symbol(
                "BTCUSDT", "local-mock", "ignored", "BinanceUSDM", no_delete_parts=True
            )

        assert ok is True
        merged_file = tmp_path / "part.00000.parquet"
        assert merged_file.exists()
        assert pq.read_table(merged_file).num_rows == 2
        assert len(deleted_batches) == 1
        assert len(deleted_batches[0][0]) == 1
        assert Path(deleted_batches[0][0][0]).name.startswith(".staging.part.")
        assert deleted_batches[0][1] == "ignored/exchange=BinanceUSDM/symbol=BTCUSDT/"
        assert part1.exists()
        assert part2.exists()

    def test_merge_empty_part_returns_false_and_missing_date_col_raises(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        # Subcase A: part exists but contains 0 rows -> returns False without writing
        empty_dir = tmp_path / "empty_part"
        empty_dir.mkdir()
        write_parquet_v3_local(_shape_usdm_klines_df([]), empty_dir / "part.1.parquet")
        mock_write = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=1),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(empty_dir)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(empty_dir / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", mock_write),
        ):
            assert run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM") is False
        mock_write.assert_not_called()

        # Subcase B: parquet file missing required 'date' column -> raises RuntimeError
        no_date_dir = tmp_path / "missing_date"
        no_date_dir.mkdir()
        pq.write_table(pa.table({"open": [100.0]}), no_date_dir / "part.1.parquet")
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=1),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_rows_s3", return_value=1),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(no_date_dir)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(no_date_dir / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[]),
            pytest.raises(RuntimeError, match="missing"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM")

    def test_merge_s3_cli_run_exit_codes(self, capsys):
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import run

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with (
            patch.dict(os.environ, env_no_bucket, clear=True),
            patch("sys.argv", ["binance-merge-parquet-s3", "--symbol", "BTCUSDT"]),
            pytest.raises(SystemExit) as exc,
        ):
            run()
        assert exc.value.code == 1

        with (
            patch("sys.argv", ["binance-merge-parquet-s3", "--symbol", "BTCUSDT", "--bucket", "bkt"]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.run_for_symbol", return_value=True),
            pytest.raises(SystemExit) as exc,
        ):
            run()
        assert exc.value.code == 0
        assert "merged to part.00000.parquet" in capsys.readouterr().out

        with (
            patch("sys.argv", ["binance-merge-parquet-s3", "--symbol", "BTCUSDT", "--bucket", "bkt"]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.run_for_symbol", return_value=False),
            pytest.raises(SystemExit) as exc,
        ):
            run()
        assert exc.value.code == 0
        assert "nothing to merge" in capsys.readouterr().out

        with (
            patch("sys.argv", ["binance-merge-parquet-s3", "--symbol", "BTCUSDT", "--bucket", "bkt"]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.run_for_symbol", side_effect=RuntimeError("validation FAILED")),
            pytest.raises(SystemExit) as exc,
        ):
            run()
        assert exc.value.code == 1

        with (
            patch("sys.argv", ["binance-merge-parquet-s3", "--symbol", "BTCUSDT", "--bucket", "bkt"]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.run_for_symbol", side_effect=OSError("S3 unavailable")),
            pytest.raises(SystemExit) as exc,
        ):
            run()
        assert exc.value.code == 1

    def test_merge_raises_on_partial_delete_failure(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        part1 = tmp_path / "part.1.parquet"
        part2 = tmp_path / "part.2.parquet"
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "100.0")]), part1)
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0 + 60_000, "101.0")]), part2)

        def fake_copy(_bucket, src_key, dst_key):
            shutil.copy2(tmp_path / Path(src_key).name, tmp_path / Path(dst_key).name)

        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[str(part1), str(part2)]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=lambda df, p: write_parquet_v3_local(df, Path(p))),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object", side_effect=fake_copy),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", return_value=1),
            pytest.raises(RuntimeError, match="cleanup incomplete"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "ignored", "BinanceUSDM")

        merged_file = tmp_path / "part.00000.parquet"
        assert merged_file.exists()
        assert pq.read_table(merged_file).num_rows == 2

    def test_merge_staging_validation_failure_preserves_canonical_and_old_parts(self, tmp_path):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        t0 = 1704067200000
        canonical = tmp_path / "part.00000.parquet"
        part1 = tmp_path / "part.1.parquet"
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0, "100.0")]), canonical)
        write_parquet_v3_local(_shape_usdm_klines_df([_make_kline(t0 + 60_000, "101.0")]), part1)
        orig_canonical_bytes = canonical.read_bytes()

        # Subcase A: staging date bounds mismatch -> copy_s3_object not called, canonical & part1 untouched
        mock_copy = MagicMock()
        deleted_batches = []

        def fake_delete(_bucket, keys, expected_prefix=None):
            deleted_batches.append((list(keys), expected_prefix))
            for k in keys:
                (tmp_path / Path(k).name).unlink(missing_ok=True)
            return len(keys)

        def write_truncated_staging(df, p):
            write_parquet_v3_local(df.iloc[:1], Path(p))

        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[str(part1)]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=write_truncated_staging),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object", mock_copy),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", side_effect=fake_delete),
            pytest.raises(RuntimeError, match="validation FAILED"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "usdm_perp_1m_v3.parquet", "BinanceUSDM")

        mock_copy.assert_not_called()
        assert canonical.read_bytes() == orig_canonical_bytes
        assert part1.exists()
        assert len(deleted_batches) == 1
        assert Path(deleted_batches[0][0][0]).name.startswith(".staging.part.")
        assert deleted_batches[0][1] == "usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/"
        assert list(tmp_path.glob(".staging.part.*.parquet")) == []

        # Subcase B: staging read fails (corrupt staging file) -> copy_s3_object not called, canonical untouched
        deleted_batches.clear()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(tmp_path)),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(tmp_path / "part.*.parquet")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", return_value=[str(part1)]),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=lambda _df, p: Path(p).write_bytes(b"corrupt")),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object", mock_copy),
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", side_effect=fake_delete),
            pytest.raises(RuntimeError, match="could not read staging object"),
        ):
            run_for_symbol("BTCUSDT", "local-mock", "usdm_perp_1m_v3.parquet", "BinanceUSDM")

        mock_copy.assert_not_called()
        assert canonical.read_bytes() == orig_canonical_bytes
        assert part1.exists()
        assert list(tmp_path.glob(".staging.part.*.parquet")) == []


@pytest.mark.integration
class TestUsdmAndFundingLiveBinanceIntegration:
    """Opt-in live read-only Binance /fapi/v1/* integration checks."""

    def test_live_usdm_klines_and_funding_rate_smoke(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            download_funding_rate,
            download_usdm_klines,
        )

        end_dt = datetime.now(tz=timezone.utc) - timedelta(hours=1)
        start_dt = end_dt - timedelta(hours=24)

        kline_df = download_usdm_klines("BTCUSDT", "1h", start_dt, end_dt)
        assert not kline_df.empty
        assert kline_df.index.name == "date"
        assert str(kline_df.index.tz) == "UTC"
        assert "quote_asset_volume" in kline_df.columns
        assert kline_df["number_of_trades"].dtype == "int64"

        funding_df = download_funding_rate("BTCUSDT", start_dt, end_dt)
        assert not funding_df.empty
        assert funding_df.index.name == "date"
        assert str(funding_df.index.tz) == "UTC"
        assert "funding_rate" in funding_df.columns
        assert funding_df["mark_price"].dtype == "float64"


class TestCliEntryPointsAndPackaging:
    """Seam 4: CLI run() exit codes, validation, exports, and pyproject scripts."""

    def test_local_usdm_cli_run_exit_codes(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import run

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--start-date", "2024-01-01"])
        assert exc.value.code == 1

        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_usdm_binance.run_for_symbol",
            return_value=5,
        ) as mock_run:
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--start-date", "2024/01/01"])
            assert exc.value.code == 0
            mock_run.assert_called_once()

    def test_local_funding_cli_run_exit_codes(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run,
        )

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--start-date", "bad"])
        assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--end-date", "bad"])
        assert exc.value.code == 1

        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.run_for_symbol",
            return_value=3,
        ) as mock_run:
            with pytest.raises(SystemExit) as exc:
                run([
                    "--symbol", "BTCUSDT",
                    "--path", str(tmp_path),
                    "--start-date", "2020/01/01",
                    "--end-date", "2024/01/01",
                    "--pause", "0.25",
                    "--chunk-rows", "5000",
                ])
            assert exc.value.code == 0
            mock_run.assert_called_once()
            assert mock_run.call_args.kwargs["pause"] == 0.25
            assert mock_run.call_args.kwargs["chunk_rows"] == 5000
            assert mock_run.call_args.kwargs["now"] == datetime(2024, 1, 1, tzinfo=timezone.utc)

    def test_s3_usdm_cli_run_exit_codes(self):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import run

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with patch.dict(os.environ, env_no_bucket, clear=True):
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT"])
            assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024-01-01"])
        assert exc.value.code == 1

        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.run_for_symbol",
            return_value=10,
        ) as mock_run:
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024/01/01"])
            assert exc.value.code == 0
            mock_run.assert_called_once()

    def test_s3_funding_cli_run_exit_codes(self):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run,
        )

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with patch.dict(os.environ, env_no_bucket, clear=True):
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT"])
            assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024-01-01"])
        assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--end-date", "2024-01-01"])
        assert exc.value.code == 1

        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.run_for_symbol",
            return_value=4,
        ) as mock_run:
            with pytest.raises(SystemExit) as exc:
                run([
                    "--symbol", "BTCUSDT",
                    "--bucket", "bkt",
                    "--start-date", "2020/01/01",
                    "--end-date", "2024/01/02",
                    "--pause", "0.2",
                    "--chunk-rows", "1000",
                ])
            assert exc.value.code == 0
            mock_run.assert_called_once()
            assert mock_run.call_args.kwargs["pause"] == 0.2
            assert mock_run.call_args.kwargs["chunk_rows"] == 1000
            assert mock_run.call_args.kwargs["now"] == datetime(2024, 1, 2, tzinfo=timezone.utc)

    def test_package_export_and_pyproject_scripts(self):
        from groai_fi_datastore_shared import Binance

        assert hasattr(Binance, "BinanceFuturesDownloader")
        assert "BinanceFuturesDownloader" in Binance.__all__

        pyproject_path = Path(__file__).resolve().parents[2] / "pyproject.toml"
        text = pyproject_path.read_text(encoding="utf-8")
        for script_name in (
            "binance-download-usdm-perp-1m",
            "binance-download-usdm-perp-1m-s3",
            "binance-download-usdm-perp-funding",
            "binance-download-usdm-perp-funding-s3",
            "binance-auto-update-usdm-s3",
        ):
            assert script_name in text

    def test_cli_default_roots_and_1m_only_guard(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            parse_arguments as parse_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run as run_usdm_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol as usdm_local_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            parse_arguments as parse_usdm_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run as run_usdm_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol as usdm_s3_fn,
        )

        assert parse_usdm_s3(["--symbol", "BTCUSDT"]).price_root == "usdm_perp_1m_v3.parquet"
        assert parse_funding_s3(["--symbol", "BTCUSDT"]).funding_root == "usdm_perp_funding_v3.parquet"

        with pytest.raises(SystemExit) as exc:
            run_usdm_local(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--tframe", "15m"])
        assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            run_usdm_s3(["--symbol", "BTCUSDT", "--bucket", "bkt", "--tframe", "15m"])
        assert exc.value.code == 1

        with pytest.raises(ValueError, match="1m-only"):
            usdm_local_fn(
                "BTCUSDT",
                "15m",
                str(tmp_path / "usdm_perp_1m_v3.parquet"),
                datetime(2024, 1, 1, tzinfo=timezone.utc),
            )

        with pytest.raises(ValueError, match="1m-only"):
            usdm_s3_fn(
                "BTCUSDT",
                "15m",
                "bkt",
                "usdm_perp_1m_v3.parquet",
                datetime(2024, 1, 1, tzinfo=timezone.utc),
            )

    def test_cli_rejects_invalid_chunk_rows_and_negative_pause(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run as run_funding_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run as run_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run as run_usdm_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol as usdm_local_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run as run_usdm_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol as usdm_s3_fn,
        )

        for cli_run, extra in (
            (run_usdm_local, ["--path", str(tmp_path)]),
            (run_funding_local, ["--path", str(tmp_path)]),
            (run_usdm_s3, ["--bucket", "bkt"]),
            (run_funding_s3, ["--bucket", "bkt"]),
        ):
            for bad_args in (["--chunk-rows", "0"], ["--chunk-rows", "-5"], ["--pause", "-0.1"]):
                with pytest.raises(SystemExit) as exc:
                    cli_run(["--symbol", "BTCUSDT", *extra, *bad_args])
                assert exc.value.code == 1

        with pytest.raises(ValueError, match="chunk_rows"):
            usdm_local_fn("BTCUSDT", "1m", str(tmp_path), datetime(2024, 1, 1, tzinfo=timezone.utc), chunk_rows=0)
        with pytest.raises(ValueError, match="pause"):
            usdm_s3_fn("BTCUSDT", "1m", "bkt", "usdm_perp_1m_v3.parquet", datetime(2024, 1, 1, tzinfo=timezone.utc), pause=-1.0)

    def test_cli_rejects_inverted_or_equal_date_range(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run as run_funding_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run as run_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run as run_usdm_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run as run_usdm_s3,
        )

        cli_specs = (
            (run_usdm_local, ["--path", str(tmp_path)], "groai_fi_datastore_shared.Binance.cli.download_usdm_binance.run_for_symbol"),
            (run_funding_local, ["--path", str(tmp_path)], "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.run_for_symbol"),
            (run_usdm_s3, ["--bucket", "bkt"], "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.run_for_symbol"),
            (run_funding_s3, ["--bucket", "bkt"], "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.run_for_symbol"),
        )
        for cli_run, extra, target in cli_specs:
            for start_s, end_s in (("2025/01/01", "2024/01/01"), ("2024/01/01", "2024/01/01")):
                with patch(target) as mock_fn:
                    with pytest.raises(SystemExit) as exc:
                        cli_run(["--symbol", "BTCUSDT", *extra, "--start-date", start_s, "--end-date", end_s])
                    assert exc.value.code == 1
                    mock_fn.assert_not_called()


class TestDownloaderValidationAndAtomicLock:
    """Direct Python API validation and atomic FileLock.refresh() tests."""

    def test_downloader_direct_api_rejects_invalid_params_before_client_call(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _call_with_retry,
            download_funding_rate,
            download_usdm_klines,
            iter_funding_rate,
            iter_usdm_klines,
        )

        fake_client = MagicMock()
        start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end_dt = datetime(2024, 1, 2, tzinfo=timezone.utc)

        for kwargs in (
            {"max_retries": -1},
            {"retry_backoff": -0.1},
            {"pause": -0.1},
            {"limit": 0},
        ):
            with pytest.raises(ValueError):
                download_usdm_klines("BTCUSDT", "1m", start_dt, end_dt, client=fake_client, **kwargs)
            with pytest.raises(ValueError):
                download_funding_rate("BTCUSDT", start_dt, end_dt, client=fake_client, **kwargs)

        for kwargs in (
            {"chunk_rows": 0},
            {"chunk_rows": -5},
            {"chunk_rows": None},
            {"max_retries": -1},
            {"retry_backoff": -0.1},
            {"pause": -0.1},
            {"limit": 0},
        ):
            with pytest.raises(ValueError):
                iter_usdm_klines("BTCUSDT", "1m", start_dt, end_dt, client=fake_client, **kwargs)
            with pytest.raises(ValueError):
                iter_funding_rate("BTCUSDT", start_dt, end_dt, client=fake_client, **kwargs)

        with pytest.raises(ValueError, match="max_retries"):
            _call_with_retry(lambda: [], max_retries=-1)
        with pytest.raises(ValueError, match="retry_backoff"):
            _call_with_retry(lambda: [], retry_backoff=-0.1)
        with pytest.raises(ValueError, match="max_retry_after"):
            _call_with_retry(lambda: [], max_retry_after=-1.0)

        fake_client.futures_klines.assert_not_called()
        fake_client.futures_funding_rate.assert_not_called()

    def test_downloader_rejects_non_finite_float_params_before_client_call(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _call_with_retry,
            _validate_pagination_params,
            download_funding_rate,
            download_usdm_klines,
            get_active_usdm_symbols,
            iter_funding_rate,
            iter_usdm_klines,
        )

        fake_client = MagicMock()
        fake_fn = MagicMock(return_value="ok")
        sleeps: list[float] = []
        start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end_dt = datetime(2024, 1, 2, tzinfo=timezone.utc)

        with patch("groai_fi_datastore_shared.Binance.BinanceFuturesDownloader._get_client") as mock_get_client:
            for bad_val in (float("nan"), float("inf"), float("-inf")):
                with pytest.raises(ValueError, match="pause"):
                    download_usdm_klines(
                        "BTCUSDT", "1m", start_dt, end_dt, client=fake_client, pause=bad_val, sleep_fn=sleeps.append
                    )
                with pytest.raises(ValueError, match="pause"):
                    iter_usdm_klines(
                        "BTCUSDT", "1m", start_dt, end_dt, client=fake_client, pause=bad_val, sleep_fn=sleeps.append
                    )
                with pytest.raises(ValueError, match="pause"):
                    download_funding_rate(
                        "BTCUSDT", start_dt, end_dt, client=fake_client, pause=bad_val, sleep_fn=sleeps.append
                    )
                with pytest.raises(ValueError, match="pause"):
                    iter_funding_rate(
                        "BTCUSDT", start_dt, end_dt, client=fake_client, pause=bad_val, sleep_fn=sleeps.append
                    )
                with pytest.raises(ValueError, match="pause"):
                    _validate_pagination_params(
                        limit=100,
                        max_limit=1000,
                        pause=bad_val,
                        chunk_rows=None,
                        require_chunk_rows=False,
                        max_retries=1,
                        retry_backoff=1.0,
                    )

                with pytest.raises(ValueError, match="retry_backoff"):
                    download_usdm_klines(
                        "BTCUSDT",
                        "1m",
                        start_dt,
                        end_dt,
                        client=fake_client,
                        retry_backoff=bad_val,
                        sleep_fn=sleeps.append,
                    )
                with pytest.raises(ValueError, match="retry_backoff"):
                    iter_usdm_klines(
                        "BTCUSDT",
                        "1m",
                        start_dt,
                        end_dt,
                        client=fake_client,
                        retry_backoff=bad_val,
                        sleep_fn=sleeps.append,
                    )
                with pytest.raises(ValueError, match="retry_backoff"):
                    download_funding_rate(
                        "BTCUSDT",
                        start_dt,
                        end_dt,
                        client=fake_client,
                        retry_backoff=bad_val,
                        sleep_fn=sleeps.append,
                    )
                with pytest.raises(ValueError, match="retry_backoff"):
                    iter_funding_rate(
                        "BTCUSDT",
                        start_dt,
                        end_dt,
                        client=fake_client,
                        retry_backoff=bad_val,
                        sleep_fn=sleeps.append,
                    )
                with pytest.raises(ValueError, match="retry_backoff"):
                    get_active_usdm_symbols(
                        client=fake_client,
                        retry_backoff=bad_val,
                        sleep_fn=sleeps.append,
                    )
                with pytest.raises(ValueError, match="retry_backoff"):
                    get_active_usdm_symbols(
                        retry_backoff=bad_val,
                        sleep_fn=sleeps.append,
                    )
                with pytest.raises(ValueError, match="retry_backoff"):
                    _call_with_retry(fake_fn, retry_backoff=bad_val, sleep_fn=sleeps.append)
                with pytest.raises(ValueError, match="retry_backoff"):
                    _validate_pagination_params(
                        limit=100,
                        max_limit=1000,
                        pause=0.0,
                        chunk_rows=None,
                        require_chunk_rows=False,
                        max_retries=1,
                        retry_backoff=bad_val,
                    )

                with pytest.raises(ValueError, match="max_retry_after"):
                    _call_with_retry(fake_fn, max_retry_after=bad_val, sleep_fn=sleeps.append)

            mock_get_client.assert_not_called()

        fake_client.futures_klines.assert_not_called()
        fake_client.futures_funding_rate.assert_not_called()
        fake_client.futures_exchange_info.assert_not_called()
        fake_fn.assert_not_called()
        assert sleeps == []

    def test_file_lock_refresh_is_atomic_and_cleans_up_on_replace_failure(self, tmp_path):
        import json
        import logging

        from groai_fi_datastore_shared.Binance.helper import FileLock

        lock_path = tmp_path / ".write.lock"
        lock = FileLock(lock_path, logging.getLogger("test_lock"), safety_buffer=0)
        lock.acquire()
        try:
            with patch("groai_fi_datastore_shared.Binance.helper.os.replace", wraps=os.replace) as mock_replace:
                lock.refresh()
                assert mock_replace.call_count == 1
            data = json.loads(lock_path.read_text(encoding="utf-8"))
            assert data["pid"] == os.getpid()
            assert list(tmp_path.glob("*.tmp")) == []

            orig_text = lock_path.read_text(encoding="utf-8")
            with (
                patch("groai_fi_datastore_shared.Binance.helper.os.replace", side_effect=OSError("disk full")),
                pytest.raises(OSError, match="disk full"),
            ):
                lock.refresh()
            assert lock_path.read_text(encoding="utf-8") == orig_text
            assert list(tmp_path.glob("*.tmp")) == []
        finally:
            lock.release()


class TestSpotOnlyGuardsAndAutoUpdateS3:
    """Spot-only CLI runtime guards and auto_update_prices_s3 merge-branch output tests."""

    def test_spot_only_clis_reject_usdm_exchange_and_non_spot_roots(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices import (
            main as auto_update_local_main,
        )
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3 import (
            main as auto_update_s3_main,
        )
        from groai_fi_datastore_shared.Binance.cli.download_price_binance import (
            run as download_spot_local_run,
        )
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run as download_spot_s3_run,
        )
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run_for_symbol as download_spot_s3_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices import (
            run as merge_spot_local_run,
        )

        non_spot_roots = (
            "usdm_perp_1m_v3.parquet",
            "usdm_perp_funding_v3.parquet",
            "usdm_prices_v3.parquet",
            "funding_rates_v3.parquet",
        )

        # S3 Spot CLIs fail fast before touching S3 or DuckDB
        for args_list in (
            ["--bucket", "bkt", "--exchange", "BinanceUSDM"],
            *[
                ["--bucket", "bkt", "--price-root", root]
                for root in non_spot_roots
            ],
        ):
            with (
                patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols") as mock_list,
                pytest.raises(SystemExit) as exc,
            ):
                auto_update_s3_main(args_list)
            assert exc.value.code == 1
            mock_list.assert_not_called()

            with (
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.run_for_symbol") as mock_dl,
                pytest.raises(SystemExit) as exc,
            ):
                download_spot_s3_run(["--symbol", "BTCUSDT", *args_list])
            assert exc.value.code == 1
            mock_dl.assert_not_called()

        with pytest.raises(ValueError, match="Spot-only"):
            download_spot_s3_fn(
                "BTCUSDT", "1m", "bkt", "usdm_perp_1m_v3.parquet",
                datetime(2024, 1, 1, tzinfo=timezone.utc), "Binance",
            )

        # Local Spot CLIs fail fast before reading local directories or downloading
        for args_list in (
            ["--exchange", "BinanceUSDM", "--path", str(tmp_path / "prices_v3.parquet")],
            *[
                ["--exchange", "Binance", "--path", str(tmp_path / root)]
                for root in non_spot_roots
            ],
        ):
            with pytest.raises(SystemExit) as exc:
                auto_update_local_main(args_list)
            assert exc.value.code == 1

            with (
                patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices.load_base_price") as mock_load,
                pytest.raises(SystemExit) as exc,
            ):
                merge_spot_local_run([*args_list, "--symbol", "BTCUSDT", "--interval_base", "1m"])
            assert exc.value.code == 1
            mock_load.assert_not_called()

            with (
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance.run_binance") as mock_dl_local,
                pytest.raises(SystemExit) as exc,
            ):
                download_spot_local_run([*args_list, "--symbol", "BTCUSDT", "--start_date", "2024/01/01"])
            assert exc.value.code == 1
            mock_dl_local.assert_not_called()

    def test_auto_update_prices_s3_merge_branches(self, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3 import (
            main as auto_update_s3_main,
        )

        # 1. merge_symbol returns True
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=5),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=60),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.merge_symbol", return_value=True),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 0
        out = capsys.readouterr().out
        assert "✓ Merged → part.00000.parquet" in out
        assert "Success: 1" in out
        assert "Failed:  0" in out

        # 2. merge_symbol returns False (0 rows)
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=0),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=60),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.merge_symbol", return_value=False),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 0
        out = capsys.readouterr().out
        assert "Nothing to merge (0 rows found)" in out
        assert "✓ Merged" not in out
        assert "Success: 1" in out
        assert "Failed:  0" in out

        # 3. merge_symbol raises -> exits 1
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=5),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=60),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.merge_symbol", side_effect=RuntimeError("S3 503")),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 1
        out = capsys.readouterr().out
        assert "✗ Merge failed" in out
        assert "✓ Merged" not in out
        assert "Success: 0" in out
        assert "Failed:  1" in out

    def test_auto_update_prices_s3_startup_exits(self):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3 import (
            main as auto_update_s3_main,
        )

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with (
            patch.dict(os.environ, env_no_bucket, clear=True),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main([])
        assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            auto_update_s3_main(["--bucket", "bkt", "--merge-threshold", "-1"])
        assert exc.value.code == 1

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols",
                side_effect=RuntimeError("S3 timeout"),
            ),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 1

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols",
                return_value=[],
            ),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 0

    def test_auto_update_prices_s3_threshold_boundary_no_delete_and_error_isolation(self, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3 import (
            main as auto_update_s3_main,
        )

        # Threshold boundary: part_count == merge_threshold (50) skips merge and exits 0
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=3),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=50),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.merge_symbol") as mock_merge,
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt", "--merge-threshold", "50"])
        assert exc.value.code == 0
        mock_merge.assert_not_called()
        assert "Skipping merge" in capsys.readouterr().out

        # part_count == 51 triggers merge, forwards --no-delete-parts, and exits 0
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=3),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=51),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.merge_symbol", return_value=True) as mock_merge,
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt", "--merge-threshold", "50", "--no-delete-parts"])
        assert exc.value.code == 0
        mock_merge.assert_called_once_with(
            symbol="BTCUSDT",
            bucket="bkt",
            price_root="prices_v3.parquet",
            exchange="Binance",
            no_delete_parts=True,
        )
        assert "✓ Merged → part.00000.parquet" in capsys.readouterr().out

        # Per-symbol download error isolation: BADUSDT failure does not abort BTCUSDT, exits 1
        def download_side_effect(**kwargs):
            if kwargs["symbol"] == "BADUSDT":
                raise RuntimeError("API down")
            return 10

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols",
                return_value=["BADUSDT", "BTCUSDT"],
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols",
                return_value={"BADUSDT", "BTCUSDT"},
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol",
                side_effect=download_side_effect,
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3",
                return_value=5,
            ) as mock_count,
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 1

        mock_count.assert_called_once_with("bkt", "prices_v3.parquet", "Binance", "BTCUSDT")
        out = capsys.readouterr().out
        assert "✗ Download failed" in out
        assert "Success: 1" in out
        assert "Failed:  1" in out
        assert "Total:   2" in out


class TestParquetV3UtilsEdgeCases:
    """Offline edge-case tests for parquet_v3_utils local writers and readers."""

    def test_write_parquet_v3_local_cleans_up_temp_file_on_failure(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        dates = pd.date_range("2024-01-01", periods=1, freq="1min", tz="UTC")
        df = pd.DataFrame(
            {"yymm": ["2401"], "open": [100.0]},
            index=pd.Index(dates, name="date"),
        )
        dest = tmp_path / "part.1.parquet"

        # Subcase A: pq.write_table fails -> no target file and no leftover *.tmp
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.parquet_v3_utils.pq.write_table",
                side_effect=OSError("disk full"),
            ),
            pytest.raises(OSError, match="disk full"),
        ):
            write_parquet_v3_local(df, dest)
        assert not dest.exists()
        assert list(tmp_path.glob("*.tmp")) == []

        # Subcase B: write valid initial file, then fail os.replace -> original preserved, no *.tmp
        write_parquet_v3_local(df, dest)
        orig_bytes = dest.read_bytes()
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.parquet_v3_utils.os.replace",
                side_effect=OSError("replace failed"),
            ),
            pytest.raises(OSError, match="replace failed"),
        ):
            write_parquet_v3_local(df, dest)
        assert dest.read_bytes() == orig_bytes
        assert list(tmp_path.glob("*.tmp")) == []

    def test_next_part_path_increments_on_same_ms_collision(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            next_part_path,
        )

        (tmp_path / "part.1704067200000.parquet").touch()
        (tmp_path / "part.1704067200001.parquet").touch()

        with patch(
            "groai_fi_datastore_shared.Binance.cli.parquet_v3_utils.time.time",
            return_value=1704067200.0,
        ):
            path = next_part_path(tmp_path)

        assert path == tmp_path / "part.1704067200002.parquet"

    def test_get_max_date_local_handles_missing_dir_empty_and_null_parts(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            get_max_date_local,
            write_parquet_v3_local,
        )

        # Missing directory
        assert get_max_date_local(tmp_path / "missing") is None

        # Empty directory
        symbol_dir = tmp_path / "BTCUSDT"
        symbol_dir.mkdir()
        assert get_max_date_local(symbol_dir) is None

        # 0-row v3 parquet file
        empty_df = pd.DataFrame(
            {"yymm": pd.Series([], dtype="object"), "open": pd.Series([], dtype="float64")},
            index=pd.DatetimeIndex([], tz="UTC", name="date"),
        )
        write_parquet_v3_local(empty_df, symbol_dir / "part.1.parquet")
        assert get_max_date_local(symbol_dir) is None

        # All-null 'date' column
        pq.write_table(
            pa.table({"date": pa.array([None], type=pa.timestamp("us", tz="UTC"))}),
            symbol_dir / "part.2.parquet",
        )
        assert get_max_date_local(symbol_dir) is None

        # Valid part alongside empty/null parts
        valid_dt = datetime(2024, 1, 2, 3, 4, tzinfo=timezone.utc)
        valid_df = pd.DataFrame(
            {"yymm": ["2401"], "open": [42000.0]},
            index=pd.DatetimeIndex([valid_dt], tz="UTC", name="date"),
        )
        write_parquet_v3_local(valid_df, symbol_dir / "part.3.parquet")
        assert get_max_date_local(symbol_dir) == valid_dt


class TestDelistingProtectionAndAutoUpdateUsdmS3:
    """Delisting protection via exchangeInfo and binance-auto-update-usdm-s3 tests."""

    def test_active_symbol_helpers_and_parse_skip_symbols(self):
        from binance.exceptions import BinanceAPIException

        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            get_active_usdm_symbols,
        )
        from groai_fi_datastore_shared.Binance.cli.shared import (
            get_active_spot_symbols,
            parse_skip_symbols,
        )

        assert parse_skip_symbols("") == set()
        assert parse_skip_symbols(" lunaUsdt , , fttusdt ") == {"LUNAUSDT", "FTTUSDT"}

        resp_503 = SimpleNamespace(headers={"Retry-After": "0"}, request=None)
        err_503 = BinanceAPIException(resp_503, 503, '{"msg": "Service Unavailable"}')

        fake_client = MagicMock()
        fake_client.get_exchange_info.side_effect = [
            err_503,
            {
                "symbols": [
                    {"symbol": "BTCUSDT", "status": "TRADING"},
                    {"symbol": "LUNAUSDT", "status": "BREAK"},
                    {"symbol": "ETHUSDT", "status": "TRADING"},
                ]
            },
        ]
        assert get_active_spot_symbols(client=fake_client, retry_backoff=0.0, sleep_fn=lambda _: None) == {
            "BTCUSDT",
            "ETHUSDT",
        }

        fake_client.futures_exchange_info.side_effect = [
            err_503,
            {
                "symbols": [
                    {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL"},
                    {"symbol": "LUNA2USDT", "status": "SETTLING", "contractType": "PERPETUAL"},
                    {"symbol": "SOLUSDT", "status": "TRADING", "contractType": "PERPETUAL"},
                ]
            },
        ]
        assert get_active_usdm_symbols(client=fake_client, retry_backoff=0.0, sleep_fn=lambda _: None) == {
            "BTCUSDT",
            "SOLUSDT",
        }

        fake_client.get_exchange_info.side_effect = None
        fake_client.get_exchange_info.return_value = {"bad": []}
        with pytest.raises(ValueError, match="get_exchange_info"):
            get_active_spot_symbols(client=fake_client)

        fake_client.futures_exchange_info.side_effect = None
        fake_client.futures_exchange_info.return_value = {"symbols": [{"symbol": "DEAD", "status": "CLOSE"}]}
        with pytest.raises(RuntimeError, match="0 TRADING"):
            get_active_usdm_symbols(client=fake_client)

    def test_get_active_usdm_symbols_filters_contract_type(self):
        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            get_active_usdm_symbols,
        )

        fake_client = MagicMock()
        fake_client.futures_exchange_info.return_value = {
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL"},
                {"symbol": "ETHUSDT", "status": "TRADING", "contractType": "PERPETUAL"},
                {"symbol": "BTCUSDT_260626", "status": "TRADING", "contractType": "CURRENT_QUARTER"},
                {"symbol": "ETHUSDT_260925", "status": "TRADING", "contractType": "NEXT_QUARTER"},
                {"symbol": "MISSINGCTUSDT", "status": "TRADING"},
                {"symbol": "LUNA2USDT", "status": "SETTLING", "contractType": "PERPETUAL"},
            ]
        }

        assert get_active_usdm_symbols(client=fake_client) == {"BTCUSDT", "ETHUSDT"}
        assert get_active_usdm_symbols(client=fake_client, contract_type=None) == {
            "BTCUSDT",
            "ETHUSDT",
            "BTCUSDT_260626",
            "ETHUSDT_260925",
            "MISSINGCTUSDT",
        }

        fake_client.futures_exchange_info.return_value = {
            "symbols": [
                {"symbol": "BTCUSDT_260626", "status": "TRADING", "contractType": "CURRENT_QUARTER"},
                {"symbol": "ETHUSDT_260925", "status": "TRADING", "contractType": "NEXT_QUARTER"},
            ]
        }
        with pytest.raises(RuntimeError, match="0 TRADING"):
            get_active_usdm_symbols(client=fake_client)

    def test_spot_auto_updaters_skip_delisted_and_support_flags(self, tmp_path, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices import (
            main as auto_update_local_main,
        )
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3 import (
            main as auto_update_s3_main,
        )

        # S3: BTCUSDT active, LUNAUSDT delisted, ETHUSDT explicitly skipped via --skip-symbols
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT", "ETHUSDT", "LUNAUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", return_value={"BTCUSDT", "ETHUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=1) as mock_dl_s3,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=1),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt", "--skip-symbols", "ethusdt"])
        assert exc.value.code == 0
        mock_dl_s3.assert_called_once()
        assert mock_dl_s3.call_args.kwargs["symbol"] == "BTCUSDT"
        out = capsys.readouterr().out
        assert "delisted/inactive" in out
        assert "Skipped: 2" in out

        # S3: --include-inactive bypasses get_active_spot_symbols
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["LUNAUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols") as mock_active_s3,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol", return_value=0) as mock_dl_s3,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3", return_value=1),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt", "--include-inactive"])
        assert exc.value.code == 0
        mock_active_s3.assert_not_called()
        mock_dl_s3.assert_called_once()

        # S3: get_active_spot_symbols error exits 1 cleanly
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.get_active_spot_symbols", side_effect=RuntimeError("API down")),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_s3_main(["--bucket", "bkt"])
        assert exc.value.code == 1

        # Local: creates empty symbol dirs so discovery works; skips LUNAUSDT while preserving folder
        exchange_dir = tmp_path / "prices_v3.parquet" / "exchange=Binance"
        (exchange_dir / "symbol=BTCUSDT").mkdir(parents=True)
        (exchange_dir / "symbol=LUNAUSDT").mkdir(parents=True)
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices.get_last_date", return_value=datetime(2024, 1, 1)),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices.download_symbol", return_value=True) as mock_dl_local,
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_local_main(["--path", str(tmp_path / "prices_v3.parquet")])
        assert exc.value.code == 0
        mock_dl_local.assert_called_once()
        assert mock_dl_local.call_args.args[0] == "BTCUSDT"
        assert (exchange_dir / "symbol=LUNAUSDT").exists()
        out = capsys.readouterr().out
        assert "Skipped: 1" in out

        # Local: download_symbol returning False increments fail_count and exits 1
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices.get_active_spot_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices.get_last_date", return_value=datetime(2024, 1, 1)),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_prices.download_symbol", return_value=False),
            pytest.raises(SystemExit) as exc,
        ):
            auto_update_local_main(["--path", str(tmp_path / "prices_v3.parquet")])
        assert exc.value.code == 1

    def test_auto_update_usdm_s3_all_datasets_and_delisting_skip(self, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols",
                side_effect=[["BTCUSDT", "LUNA2USDT"], ["BTCUSDT", "ETHUSDT"]],
            ) as mock_list,
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.get_active_usdm_symbols",
                return_value={"BTCUSDT", "ETHUSDT"},
            ) as mock_active,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_usdm_symbol", return_value=10) as mock_dl_k,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_funding_symbol", return_value=3) as mock_dl_f,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.count_parts_s3", side_effect=[60, 1]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.merge_symbol", return_value=True) as mock_merge,
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(["--bucket", "bkt", "--skip-symbols", "ETHUSDT"])
        assert exc.value.code == 0
        assert mock_list.call_count == 2
        mock_active.assert_called_once()
        mock_dl_k.assert_called_once()
        assert mock_dl_k.call_args.kwargs["symbol"] == "BTCUSDT"
        mock_dl_f.assert_called_once()
        assert mock_dl_f.call_args.kwargs["symbol"] == "BTCUSDT"
        mock_merge.assert_called_once()
        out = capsys.readouterr().out
        assert "Success: 2" in out
        assert "Skipped: 2" in out
        assert "Failed:  0" in out

    def test_auto_update_usdm_s3_dataset_filters_empty_and_errors(self):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )

        # --dataset klines only
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols", return_value=["BTCUSDT"]) as mock_list,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.get_active_usdm_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_usdm_symbol", return_value=2) as mock_dl_k,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_funding_symbol") as mock_dl_f,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.count_parts_s3", return_value=1),
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(["--bucket", "bkt", "--dataset", "klines"])
        assert exc.value.code == 0
        mock_list.assert_called_once_with("bkt", "usdm_perp_1m_v3.parquet", "BinanceUSDM")
        mock_dl_k.assert_called_once()
        mock_dl_f.assert_not_called()

        # --dataset funding + --include-inactive
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols", return_value=["LUNA2USDT"]) as mock_list,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.get_active_usdm_symbols") as mock_active,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_usdm_symbol") as mock_dl_k,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_funding_symbol", return_value=1) as mock_dl_f,
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.count_parts_s3", return_value=1),
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(["--bucket", "bkt", "--dataset", "funding", "--include-inactive"])
        assert exc.value.code == 0
        mock_list.assert_called_once_with("bkt", "usdm_perp_funding_v3.parquet", "BinanceUSDM")
        mock_active.assert_not_called()
        mock_dl_k.assert_not_called()
        mock_dl_f.assert_called_once()

        # 0 symbols exits 0 without querying Binance futures_exchange_info
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols", return_value=[]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.get_active_usdm_symbols") as mock_active,
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(["--bucket", "bkt"])
        assert exc.value.code == 0
        mock_active.assert_not_called()

        # Validation failures exit 1
        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with patch.dict(os.environ, env_no_bucket, clear=True):
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main([])
            assert exc.value.code == 1

        for bad_argv in (
            ["--bucket", "bkt", "--exchange", "Binance"],
            ["--bucket", "bkt", "--price-root", "prices_v3.parquet"],
            ["--bucket", "bkt", "--funding-root", "prices_v3.parquet"],
            ["--bucket", "bkt", "--merge-threshold", "-1"],
            ["--bucket", "bkt", "--chunk-rows", "0"],
            ["--bucket", "bkt", "--pause", "-0.1"],
        ):
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main(bad_argv)
            assert exc.value.code == 1

        # futures_exchange_info failure exits 1
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.get_active_usdm_symbols", side_effect=RuntimeError("API down")),
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(["--bucket", "bkt", "--dataset", "klines"])
        assert exc.value.code == 1

        # Per-symbol failure increments fail_count and exits 1
        with (
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols", return_value=["BTCUSDT"]),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.get_active_usdm_symbols", return_value={"BTCUSDT"}),
            patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_usdm_symbol", side_effect=RuntimeError("boom")),
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(["--bucket", "bkt", "--dataset", "klines"])
        assert exc.value.code == 1


