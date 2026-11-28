"""Tests for Binance USD-M Futures klines & funding rate downloaders and CLIs."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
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


class TestS3UsdmAndFundingStorage:
    """Seam 3c: S3 run_for_symbol catch-up with mocked S3 boundary."""

    def test_s3_usdm_cold_start_resume_and_noop(self):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            build_v3_parquet_table,
        )

        t0 = 1704067200000
        t1 = t0 + 60_000
        t2 = t0 + 120_000

        fake_client = MagicMock()
        fake_client.futures_klines.return_value = [_make_kline(t0, "42000.0"), _make_kline(t1, "42100.0")]
        written = []

        def fake_write(df, s3_path):
            build_v3_parquet_table(df)
            written.append((df, s3_path))

        with patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.get_max_date_s3", return_value=None), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.write_parquet_to_s3", side_effect=fake_write):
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
        assert written[0][1].startswith(
            "s3://test-bucket/usdm_prices_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part."
        )

        # Resume from existing_max = t1 -> start at t2
        fake_client.futures_klines.reset_mock()
        fake_client.futures_klines.return_value = [_make_kline(t2, "42200.0")]
        existing_max = datetime(2024, 1, 1, 0, 1, tzinfo=timezone.utc)
        with patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.get_max_date_s3", return_value=existing_max), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.write_parquet_to_s3", side_effect=fake_write):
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
        with patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.get_max_date_s3", return_value=datetime(2024, 1, 1, 0, 2, tzinfo=timezone.utc)), \
             patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.write_parquet_to_s3", side_effect=fake_write):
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

    def test_s3_funding_rate_cold_start_resume_and_noop(self):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            build_v3_parquet_table,
        )

        t0 = 1704067200000
        t1 = t0 + 8 * 3600 * 1000
        t2 = t1 + 8 * 3600 * 1000

        fake_client = MagicMock()
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "BTCUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": ""},
            {"symbol": "BTCUSDT", "fundingTime": t1, "fundingRate": "0.0002", "markPrice": "42000.0"},
        ]
        written = []

        def fake_write(df, s3_path):
            build_v3_parquet_table(df)
            written.append((df, s3_path))

        with patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3", return_value=None), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.write_parquet_to_s3", side_effect=fake_write):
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
        assert written[0][1].startswith(
            "s3://test-bucket/funding_rates_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part."
        )

        # Resume from existing_max = t1 -> start at t1 + 1ms
        fake_client.futures_funding_rate.reset_mock()
        fake_client.futures_funding_rate.return_value = [
            {"symbol": "BTCUSDT", "fundingTime": t2, "fundingRate": "-0.0001", "markPrice": "42500.0"}
        ]
        existing_max = datetime(2024, 1, 1, 8, 0, tzinfo=timezone.utc)
        with patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3", return_value=existing_max), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.write_parquet_to_s3", side_effect=fake_write):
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
        with patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect"), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3", return_value=MagicMock()), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3", return_value=datetime(2024, 1, 1, 16, 0, tzinfo=timezone.utc)), \
             patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.write_parquet_to_s3", side_effect=fake_write):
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
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import run

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--start-date", "bad"])
        assert exc.value.code == 1

        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.run_for_symbol",
            return_value=3,
        ) as mock_run:
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT", "--path", str(tmp_path), "--start-date", "2020/01/01"])
            assert exc.value.code == 0
            mock_run.assert_called_once()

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
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import run

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with patch.dict(os.environ, env_no_bucket, clear=True):
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT"])
            assert exc.value.code == 1

        with pytest.raises(SystemExit) as exc:
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024-01-01"])
        assert exc.value.code == 1

        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.run_for_symbol",
            return_value=4,
        ) as mock_run:
            with pytest.raises(SystemExit) as exc:
                run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2020/01/01"])
            assert exc.value.code == 0
            mock_run.assert_called_once()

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





