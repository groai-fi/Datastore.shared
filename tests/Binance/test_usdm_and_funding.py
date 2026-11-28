"""Tests for Binance USD-M Futures klines & funding rate downloaders and CLIs."""
from __future__ import annotations

import os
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
        run_for_symbol(
            symbol="BTCUSDT",
            tframe="1M",
            root_path=str(tmp_path),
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
            root_path=str(tmp_path),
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
                price_root="usdm_prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 0, 2, tzinfo=timezone.utc),
            )

        assert rows1 == 2
        assert len(written) == 1
        assert written[0][0].startswith(
            "test-bucket/usdm_prices_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part."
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
                price_root="usdm_prices_v3.parquet",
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
                price_root="usdm_prices_v3.parquet",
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
                funding_root="funding_rates_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                exchange="BinanceUSDM",
                client=fake_client,
                now=datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc),
            )

        assert rows1 == 2
        assert len(written) == 1
        assert written[0][0].startswith(
            "test-bucket/funding_rates_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part."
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
                funding_root="funding_rates_v3.parquet",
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
                funding_root="funding_rates_v3.parquet",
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
                "BTCUSDT", "1m", "bkt", "usdm_prices_v3.parquet",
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
                "BTCUSDT", "bkt", "funding_rates_v3.parquet",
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
                    "BTCUSDT", "1m", "bkt", "usdm_prices_v3.parquet",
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
                "BTCUSDT", "bkt", "funding_rates_v3.parquet",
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
                funding_root="funding_rates_v3.parquet",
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

        def fake_list_part_keys(bucket, price_root, ex, sym, exclude=None):
            return [
                str(p)
                for p in sorted(symbol_dir.glob("part.*.parquet"))
                if p.name != exclude
            ]

        def fake_delete(bucket, keys):
            for k in keys:
                Path(k).unlink()
            return len(keys)

        with patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: con), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix", return_value=str(symbol_dir)), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob", return_value=str(symbol_dir / "part.*.parquet")), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys", side_effect=fake_list_part_keys), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys", side_effect=fake_delete), \
             patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3", side_effect=lambda df, p: write_parquet_v3_local(df, Path(p))):
            return run_for_symbol(
                symbol=symbol,
                bucket="local-mock",
                price_root="ignored",
                exchange=exchange,
            )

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
        assert pq.read_table(parts[0]).num_rows == 3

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
        import duckdb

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
            patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3", side_effect=lambda con: duckdb.connect()),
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

        funding_df = download_funding_rate("BTCUSDT", start_dt, end_dt)
        assert not funding_df.empty
        assert funding_df.index.name == "date"
        assert str(funding_df.index.tz) == "UTC"
        assert "funding_rate" in funding_df.columns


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
            "binance-download-usdm",
            "binance-download-usdm-s3",
            "binance-download-funding-rate",
            "binance-download-funding-rate-s3",
        ):
            assert script_name in text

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
            usdm_s3_fn("BTCUSDT", "1m", "bkt", "usdm_prices_v3.parquet", datetime(2024, 1, 1, tzinfo=timezone.utc), pause=-1.0)





