"""Offline unit tests for DuckDB USD-M 1m klines + summed-funding resampler."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import duckdb
import pandas as pd
import pytest

from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import write_parquet_v3_local
from groai_fi_datastore_shared.Binance.cli.usdm_resample import (
    DEFAULT_EXCHANGE,
    EXTENDED_RESAMPLE_COLUMNS,
    KF3D_CSV_COLUMNS,
    TIMEFRAME_DURATION_MS,
    GapReport,
    detect_missing_bar_gaps,
    export_kf3d_csv,
    parse_utc_timestamp,
    resample_usdm,
    run,
    validate_funding_jitter_ms,
    validate_timeframe,
)

# ── Synthetic Parquet v3 fixture builders ────────────────────────────────────

def _make_1m_kline_df(
    start_utc: datetime,
    minutes: int,
    *,
    skip_minutes: set[int] | None = None,
    base_price: float = 93_500.0,
    shuffle: bool = False,
) -> pd.DataFrame:
    """Create a PRICE_PARQUET_V3_SPEC-compliant USD-M 1m kline DataFrame."""
    skip = skip_minutes or set()
    rows: list[dict[str, object]] = []
    dates: list[datetime] = []
    for idx in range(minutes):
        if idx in skip:
            continue
        ts = start_utc + timedelta(minutes=idx)
        dates.append(ts)
        open_px = base_price + idx * 1.0
        high_px = open_px + 25.0 + (idx % 7)
        low_px = open_px - 15.0 - (idx % 5)
        close_px = open_px + 3.5
        vol = 10.0 + (idx % 10)
        qvol = vol * close_px
        trades = 100 + idx
        tb_base = vol * 0.4
        tb_quote = qvol * 0.4
        rows.append(
            {
                "yymm": ts.strftime("%y%m"),
                "open": float(open_px),
                "high": float(high_px),
                "low": float(low_px),
                "close": float(close_px),
                "volume": float(vol),
                "quote_asset_volume": float(qvol),
                "number_of_trades": int(trades),
                "taker_buy_base_asset_volume": float(tb_base),
                "taker_buy_quote_asset_volume": float(tb_quote),
            }
        )

    df = pd.DataFrame(rows, index=pd.DatetimeIndex(dates, name="date", tz="UTC"))
    df["number_of_trades"] = df["number_of_trades"].astype("int64")
    if shuffle:
        df = df.iloc[::-1].copy()
    return df


def _make_funding_df(events: list[tuple[datetime, float, float | None]]) -> pd.DataFrame:
    """Create a PRICE_PARQUET_V3_SPEC-compliant USD-M funding rate DataFrame."""
    dates = [ts for ts, _, _ in events]
    rows = [
        {
            "yymm": ts.strftime("%y%m"),
            "funding_rate": float(rate),
            "mark_price": float("nan") if mark is None else float(mark),
        }
        for ts, rate, mark in events
    ]
    return pd.DataFrame(rows, index=pd.DatetimeIndex(dates, name="date", tz="UTC"))


def _write_dataset(
    tmp_path: Path,
    symbol: str,
    kline_parts: dict[str, pd.DataFrame],
    funding_parts: dict[str, pd.DataFrame] | None = None,
    *,
    exchange: str = DEFAULT_EXCHANGE,
) -> tuple[Path, Path]:
    """Write local Parquet v3 kline and funding part files using canonical writer."""
    kline_root = tmp_path / "usdm_perp_1m_v3.parquet"
    funding_root = tmp_path / "usdm_perp_funding_v3.parquet"

    kline_dir = kline_root / f"exchange={exchange}" / f"symbol={symbol}"
    for fname, df in kline_parts.items():
        write_parquet_v3_local(df, kline_dir / fname)

    if funding_parts is not None:
        funding_dir = funding_root / f"exchange={exchange}" / f"symbol={symbol}"
        for fname, df in funding_parts.items():
            write_parquet_v3_local(df, funding_dir / fname)

    return kline_root, funding_root


# ── Validation & fail-fast tests ─────────────────────────────────────────────

class TestValidationFailFast:
    @pytest.mark.parametrize(
        "bad_tf",
        ["1m", "5m", "30m", "2h", "15M", "1H", "1D", "1M", "", "invalid", None, 60],
    )
    def test_unsupported_timeframe_raises(self, bad_tf: object) -> None:
        with pytest.raises(ValueError, match="Unsupported timeframe"):
            validate_timeframe(bad_tf)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "bad_ts",
        [
            datetime(2025, 1, 1, 0, 0),  # naive datetime
            pd.Timestamp("2025-01-01 00:00:00"),  # naive Timestamp
            "2025-01-01T00:00:00",  # naive ISO string
            "2025-01-01 00:00:00",  # naive space-separated
            "2025-01-01",  # date-only without timezone
            "2025/01/01",  # slash date without timezone
            "2025-02-30T00:00:00Z",  # impossible calendar date
            "not-a-timestamp",
            "",
            "   ",
            1735689600000,  # raw int
            None,
        ],
    )
    def test_naive_or_unparseable_timestamp_raises(self, bad_ts: object) -> None:
        with pytest.raises(ValueError):
            parse_utc_timestamp(bad_ts)  # type: ignore[arg-type]

    def test_explicit_timezone_offset_normalizes_to_utc(self) -> None:
        dt_z = parse_utc_timestamp("2025-01-01T00:00:00Z")
        dt_plus8 = parse_utc_timestamp("2025-01-01T08:00:00+08:00")
        dt_frac = parse_utc_timestamp("2025-01-01T00:00:00.5Z")
        assert dt_z == datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        assert dt_plus8 == dt_z
        assert dt_frac == datetime(2025, 1, 1, 0, 0, 0, 500_000, tzinfo=timezone.utc)

    def test_start_ge_end_or_sub_bar_window_raises(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 60)},
            {"part.00000.parquet": _make_funding_df([(t0, 0.0001, 93_500.0)])},
        )

        # start == end
        with pytest.raises(ValueError, match="strictly earlier"):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0,
                t0,
                kline_root=kline_root,
                funding_root=funding_root,
            )

        # start > end
        with pytest.raises(ValueError, match="strictly earlier"):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0 + timedelta(hours=2),
                t0,
                kline_root=kline_root,
                funding_root=funding_root,
            )

        # sub-bar window (30m for 1h timeframe)
        with pytest.raises(ValueError, match="0 complete"):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0,
                t0 + timedelta(minutes=30),
                kline_root=kline_root,
                funding_root=funding_root,
            )

    @pytest.mark.parametrize("bad_jitter", [-1, True, False, 60_000, 1.5, "5000"])
    def test_invalid_funding_jitter_raises(self, bad_jitter: object) -> None:
        with pytest.raises(ValueError, match="funding_jitter_ms"):
            validate_funding_jitter_ms(bad_jitter, "1h")  # type: ignore[arg-type]

    def test_target_isolation_and_missing_dirs_fail_fast(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(hours=1)

        # Spot exchange rejected
        with pytest.raises(ValueError, match="BinanceUSDM"):
            resample_usdm("BTCUSDT", "1h", t0, t1, exchange="Binance")

        # Spot root rejected
        with pytest.raises(ValueError, match=r"prices_v3\.parquet"):
            resample_usdm("BTCUSDT", "1h", t0, t1, kline_root=tmp_path / "prices_v3.parquet")

        # Swapped roots rejected
        with pytest.raises(ValueError, match=r"usdm_perp_funding_v3\.parquet"):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0,
                t1,
                kline_root=tmp_path / "usdm_perp_funding_v3.parquet",
                funding_root=tmp_path / "usdm_perp_funding_v3.parquet",
            )

        # Identical custom roots rejected
        same = tmp_path / "custom_usdm.parquet"
        with pytest.raises(ValueError, match="distinct dataset roots"):
            resample_usdm("BTCUSDT", "1h", t0, t1, kline_root=same, funding_root=same)

        # Missing kline dir
        with pytest.raises(FileNotFoundError, match="kline"):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0,
                t1,
                kline_root=tmp_path / "usdm_perp_1m_v3.parquet",
                funding_root=tmp_path / "usdm_perp_funding_v3.parquet",
            )

        # Missing funding dir fails fast by default
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 60)},
            funding_parts=None,
        )
        with pytest.raises(FileNotFoundError, match="funding"):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0,
                t1,
                kline_root=kline_root,
                funding_root=funding_root,
            )

        # Local mode with require_funding=False falls back to 0.0 funding when dir is missing
        res_no_fund = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t1,
            kline_root=kline_root,
            funding_root=funding_root,
            require_funding=False,
        )
        assert len(res_no_fund.df) == 1
        assert res_no_fund.df["funding_rate"].tolist() == [0.0]
        assert res_no_fund.df["funding_events"].tolist() == [0]


# ── OHLCV + extended USD-M aggregation across 15m / 1h / 4h / 1d ─────────────

class TestOhlcvAndTimeframes:
    @pytest.mark.parametrize(
        ("timeframe", "expected_bars", "expected_1m_per_bar"),
        [
            ("15m", 96, 15),
            ("1h", 24, 60),
            ("4h", 6, 240),
            ("1d", 1, 1440),
        ],
    )
    def test_all_four_timeframes_ohlcv_extended_and_close_ts_ms(
        self,
        tmp_path: Path,
        timeframe: str,
        expected_bars: int,
        expected_1m_per_bar: int,
    ) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_df = _make_1m_kline_df(t0, 1440, shuffle=True)
        funding_df = _make_funding_df(
            [
                (datetime(2025, 1, 1, 8, 0, 2, tzinfo=timezone.utc), 0.0001, 94_000.0),
                (datetime(2025, 1, 1, 16, 0, 0, tzinfo=timezone.utc), -0.0002, None),
                (datetime(2025, 1, 2, 0, 0, 2, tzinfo=timezone.utc), 0.0003, 94_500.0),
            ]
        )
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": kline_df},
            {"part.00000.parquet": funding_df},
        )

        res = resample_usdm(
            "BTCUSDT",
            timeframe,
            "2025-01-01T00:00:00Z",
            "2025-01-02T00:00:00Z",
            kline_root=kline_root,
            funding_root=funding_root,
        )

        assert res.source == "local"
        assert tuple(res.df.columns) == EXTENDED_RESAMPLE_COLUMNS
        assert len(res.df) == expected_bars
        assert not res.gap_report.has_gaps
        assert res.gap_report.expected_bars == expected_bars
        assert res.gap_report.actual_bars == expected_bars
        assert res.gap_report.missing_bar_count == 0
        assert res.gap_report.incomplete_bar_count == 0

        bar_ms = TIMEFRAME_DURATION_MS[timeframe]
        assert (res.df["close_ts_ms"] - res.df["open_ts_ms"] == bar_ms).all()
        assert res.df["close_ts_ms"].dtype == "int64"
        assert res.df["number_of_trades"].dtype == "int64"
        assert (res.df["source_1m_count"] == expected_1m_per_bar).all()

        # Verify FIRST(open ORDER BY date), MAX(high), MIN(low), LAST(close ORDER BY date),
        # and exact SUMs on the first bar (despite shuffled Parquet rows!)
        sorted_k = kline_df.sort_index()
        first_slice = sorted_k.iloc[:expected_1m_per_bar]
        row0 = res.df.iloc[0]
        assert row0["open_ts_ms"] == 1735689600000
        assert row0["close_ts_ms"] == 1735689600000 + bar_ms
        assert row0["open"] == pytest.approx(first_slice["open"].iloc[0])
        assert row0["high"] == pytest.approx(first_slice["high"].max())
        assert row0["low"] == pytest.approx(first_slice["low"].min())
        assert row0["close"] == pytest.approx(first_slice["close"].iloc[-1])
        assert row0["volume"] == pytest.approx(first_slice["volume"].sum())
        assert row0["quote_asset_volume"] == pytest.approx(first_slice["quote_asset_volume"].sum())
        assert int(row0["number_of_trades"]) == int(first_slice["number_of_trades"].sum())
        assert row0["taker_buy_base_asset_volume"] == pytest.approx(
            first_slice["taker_buy_base_asset_volume"].sum()
        )
        assert row0["taker_buy_quote_asset_volume"] == pytest.approx(
            first_slice["taker_buy_quote_asset_volume"].sum()
        )

        # Total summed funding across the full 24h day MUST equal 0.0001 - 0.0002 + 0.0003 = 0.0002
        assert res.df["funding_rate"].sum() == pytest.approx(0.0002, abs=1e-12)
        assert int(res.df["funding_events"].sum()) == 3

        if timeframe == "1h":
            # Matches issue #12 example: 2025-01-01T00:00:00Z 1h bar -> close_ts_ms = 1735693200000
            assert int(res.df.iloc[0]["close_ts_ms"]) == 1735693200000
        if timeframe == "1d":
            # 1d bar sums all 3 settlements (NEVER AVG=6.67e-5 or LAST=0.0003)
            assert res.df.iloc[0]["funding_rate"] == pytest.approx(0.0002, abs=1e-12)
            assert res.df.iloc[0]["funding_rate"] != pytest.approx(0.0002 / 3.0, abs=1e-7)
            assert res.df.iloc[0]["funding_rate"] != pytest.approx(0.0003, abs=1e-7)

    def test_multipart_deduplication_prefers_latest_part_id(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        old_k = _make_1m_kline_df(t0, 60, base_price=100.0)
        # Newer part overrides the first 10 minutes with updated prices/volumes
        new_k = _make_1m_kline_df(t0, 10, base_price=200.0)

        old_f = _make_funding_df([(datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc), 0.0005, 100.0)])
        new_f = _make_funding_df([(datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc), 0.0009, 200.0)])

        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {
                "part.00000.parquet": old_k,
                "part.1735693200000.parquet": new_k,
            },
            {
                "part.00000.parquet": old_f,
                "part.1735693200000.parquet": new_f,
            },
        )

        res = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t0 + timedelta(hours=1),
            kline_root=kline_root,
            funding_root=funding_root,
        )

        assert len(res.df) == 1
        row = res.df.iloc[0]
        assert int(row["source_1m_count"]) == 60  # NOT 70 (deduplicated!)
        assert row["open"] == pytest.approx(200.0)  # latest part won
        assert row["funding_rate"] == pytest.approx(0.0009, abs=1e-12)  # NOT 0.0014!
        assert int(row["funding_events"]) == 1

    def test_caller_duckdb_non_utc_timezone_preserved_and_buckets_stay_utc(
        self, tmp_path: Path
    ) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "ETHUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 1440)},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 8, 0, 0, tzinfo=timezone.utc), 0.0001, 3_200.0)]
                )
            },
        )

        con = duckdb.connect()
        try:
            con.execute("SET TimeZone = 'America/New_York'")
            res = resample_usdm(
                "ETHUSDT",
                "1d",
                t0,
                t0 + timedelta(days=1),
                kline_root=kline_root,
                funding_root=funding_root,
                con=con,
            )
            assert len(res.df) == 1
            assert int(res.df.iloc[0]["open_ts_ms"]) == 1735689600000
            assert int(res.df.iloc[0]["close_ts_ms"]) == 1735689600000 + 86_400_000
            # Caller session TZ restored
            tz_after = con.execute("SELECT current_setting('TimeZone')").fetchone()[0]
            assert tz_after == "America/New_York"
        finally:
            con.close()


# ── Funding rate snapping, jitter & SUM semantics ────────────────────────────

class TestFundingSnappingAndSum:
    def test_jittered_settlements_snap_into_half_open_bar_close(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        # 10 hours: 00:00 -> 10:00 UTC
        kline_df = _make_1m_kline_df(t0, 10 * 60)
        funding_df = _make_funding_df(
            [
                # +2s after start_utc (00:00:02Z) -> snaps to 00:00:00Z -> belongs to PREVIOUS day (EXCLUDED!)
                (datetime(2025, 1, 1, 0, 0, 2, tzinfo=timezone.utc), 0.9999, 93_500.0),
                # -2s before 04:00 (03:59:58Z) -> snaps to 04:00:00Z -> bar (03:00, 04:00]
                (datetime(2025, 1, 1, 3, 59, 58, tzinfo=timezone.utc), 0.00015, 93_600.0),
                # +2s after 08:00 (08:00:02Z) -> snaps to 08:00:00Z -> bar (07:00, 08:00]
                (datetime(2025, 1, 1, 8, 0, 2, tzinfo=timezone.utc), 0.00025, 93_700.0),
                # +6s after 08:00 (08:00:06Z) -> BEYOND default 5s tolerance -> bar (08:00, 09:00]
                (datetime(2025, 1, 1, 8, 0, 6, tzinfo=timezone.utc), 0.00005, 93_710.0),
                # +2s after end_utc (10:00:02Z) -> snaps to 10:00:00Z -> INCLUDED in final bar (09:00, 10:00]
                (datetime(2025, 1, 1, 10, 0, 2, tzinfo=timezone.utc), -0.00010, 93_800.0),
            ]
        )
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": kline_df},
            {"part.00000.parquet": funding_df},
        )

        res = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t0 + timedelta(hours=10),
            kline_root=kline_root,
            funding_root=funding_root,
        )

        assert len(res.df) == 10
        rates_by_hour = {
            int((ts - 1735689600000) // 3_600_000): float(rate)
            for ts, rate in zip(res.df["close_ts_ms"], res.df["funding_rate"])
        }
        assert rates_by_hour[1] == 0.0  # 00:00:02Z excluded!
        assert rates_by_hour[2] == 0.0
        assert rates_by_hour[3] == 0.0
        assert rates_by_hour[4] == pytest.approx(0.00015, abs=1e-12)  # 03:59:58Z
        assert rates_by_hour[5] == 0.0
        assert rates_by_hour[6] == 0.0
        assert rates_by_hour[7] == 0.0
        assert rates_by_hour[8] == pytest.approx(0.00025, abs=1e-12)  # 08:00:02Z snapped back
        assert rates_by_hour[9] == pytest.approx(0.00005, abs=1e-12)  # 08:00:06Z beyond 5s tolerance
        assert rates_by_hour[10] == pytest.approx(-0.00010, abs=1e-12)  # 10:00:02Z included in last bar

    def test_hourly_funding_sums_four_settlements_into_4h_bar(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_df = _make_1m_kline_df(t0, 8 * 60)
        # 1h-funding contract over first 4h bar; zero settlements in second 4h bar
        funding_df = _make_funding_df(
            [
                (datetime(2025, 1, 1, 1, 0, 1, tzinfo=timezone.utc), 0.0001, 10.0),
                (datetime(2025, 1, 1, 2, 0, 0, tzinfo=timezone.utc), 0.0002, 10.1),
                (datetime(2025, 1, 1, 3, 59, 59, tzinfo=timezone.utc), 0.0003, 10.2),
                (datetime(2025, 1, 1, 3, 0, 2, tzinfo=timezone.utc), 0.0004, 10.15),
            ]
        )
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "ALTUSDT",
            {"part.00000.parquet": kline_df},
            {"part.00000.parquet": funding_df},
        )

        res = resample_usdm(
            "ALTUSDT",
            "4h",
            t0,
            t0 + timedelta(hours=8),
            kline_root=kline_root,
            funding_root=funding_root,
        )

        assert len(res.df) == 2
        assert res.df.iloc[0]["funding_rate"] == pytest.approx(0.0010, abs=1e-12)
        assert int(res.df.iloc[0]["funding_events"]) == 4
        assert res.df.iloc[1]["funding_rate"] == 0.0
        assert int(res.df.iloc[1]["funding_events"]) == 0

    def test_millisecond_jitter_and_zero_tolerance_boundary(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_df = _make_1m_kline_df(t0, 3 * 60)
        funding_df = _make_funding_df(
            [
                # +3ms after 01:00 (typical Binance engine latency)
                (datetime(2025, 1, 1, 1, 0, 0, 3_000, tzinfo=timezone.utc), 0.00012, 93_500.0),
                # -2ms before 02:00
                (datetime(2025, 1, 1, 1, 59, 59, 998_000, tzinfo=timezone.utc), 0.00018, 93_600.0),
            ]
        )
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": kline_df},
            {"part.00000.parquet": funding_df},
        )

        # Default +/-5s snaps 01:00:00.003Z into bar (00:00, 01:00] and 01:59:59.998Z into (01:00, 02:00]
        res_default = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t0 + timedelta(hours=3),
            kline_root=kline_root,
            funding_root=funding_root,
        )
        assert res_default.df["funding_rate"].tolist() == [
            pytest.approx(0.00012, abs=1e-12),
            pytest.approx(0.00018, abs=1e-12),
            0.0,
        ]

        # With funding_jitter_ms=0, 01:00:00.003Z is NOT snapped backward and lands in (01:00, 02:00]
        res_strict = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t0 + timedelta(hours=3),
            kline_root=kline_root,
            funding_root=funding_root,
            funding_jitter_ms=0,
        )
        assert res_strict.df["funding_rate"].tolist() == [
            0.0,
            pytest.approx(0.00030, abs=1e-12),
            0.0,
        ]


# ── Window clipping & missing-bar gap detection ──────────────────────────────

class TestWindowClippingAndGaps:
    def test_global_window_clips_outside_candles_and_unaligned_edges(self, tmp_path: Path) -> None:
        # Write 6 hours of 1m data (00:00 -> 06:00 UTC)
        data_start = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_df = _make_1m_kline_df(data_start, 6 * 60)
        funding_df = _make_funding_df(
            [
                (datetime(2025, 1, 1, 2, 0, 1, tzinfo=timezone.utc), 0.0002, 93_500.0),
                (datetime(2025, 1, 1, 4, 0, 0, tzinfo=timezone.utc), 0.0004, 93_600.0),
            ]
        )
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": kline_df},
            {"part.00000.parquet": funding_df},
        )

        # Unaligned window [00:15Z, 03:30Z) at 1h -> ONLY complete bars [01:00->02:00, 02:00->03:00]
        res = resample_usdm(
            "BTCUSDT",
            "1h",
            "2025-01-01T00:15:00Z",
            "2025-01-01T03:30:00Z",
            kline_root=kline_root,
            funding_root=funding_root,
        )

        assert len(res.df) == 2
        assert res.df["open_ts_ms"].tolist() == [1735693200000, 1735696800000]
        assert res.df["close_ts_ms"].tolist() == [1735696800000, 1735700400000]
        assert (res.df["source_1m_count"] == 60).all()
        assert res.df["funding_rate"].tolist() == [pytest.approx(0.0002, abs=1e-12), 0.0]
        assert not res.gap_report.has_gaps

    def test_detects_contiguous_missing_bar_gaps_and_incomplete_bars(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        # 8 hours (480 mins):
        # - Hour 1 (mins 60..119): drop 10 minutes (mins 70..79) -> incomplete bar (50/60)
        # - Hours 2 & 3 (mins 120..239): drop all 120 mins -> 2-bar contiguous gap
        # - Hour 6 (mins 360..419): drop all 60 mins -> 1-bar gap
        skip = set(range(70, 80)) | set(range(120, 240)) | set(range(360, 420))
        kline_df = _make_1m_kline_df(t0, 8 * 60, skip_minutes=skip)
        funding_df = _make_funding_df(
            [(datetime(2025, 1, 1, 8, 0, 0, tzinfo=timezone.utc), 0.0001, 93_500.0)]
        )
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": kline_df},
            {"part.00000.parquet": funding_df},
        )

        res = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t0 + timedelta(hours=8),
            kline_root=kline_root,
            funding_root=funding_root,
        )

        report: GapReport = res.gap_report
        assert report.has_gaps is True
        assert report.expected_bars == 8
        assert report.actual_bars == 5
        assert report.missing_bar_count == 3
        assert report.incomplete_bar_count == 1
        assert report.incomplete_close_ts_ms == (1735689600000 + 2 * 3_600_000,)
        assert len(report.gaps) == 2

        gap0, gap1 = report.gaps
        assert gap0.missing_bars == 2
        assert gap0.start_open_utc == datetime(2025, 1, 1, 2, 0, tzinfo=timezone.utc)
        assert gap0.end_close_utc == datetime(2025, 1, 1, 4, 0, tzinfo=timezone.utc)
        assert gap0.start_close_ts_ms == 1735689600000 + 3 * 3_600_000
        assert gap0.end_close_ts_ms == 1735689600000 + 4 * 3_600_000

        assert gap1.missing_bars == 1
        assert gap1.start_open_utc == datetime(2025, 1, 1, 6, 0, tzinfo=timezone.utc)
        assert gap1.end_close_utc == datetime(2025, 1, 1, 7, 0, tzinfo=timezone.utc)

        summary = report.summary()
        assert "missing=3" in summary
        assert "2 gap(s)" in summary
        assert "incomplete=1" in summary

        # Standalone helper reproduces identical GapReport
        standalone = detect_missing_bar_gaps(
            res.df,
            symbol="BTCUSDT",
            timeframe="1h",
            start_utc=t0,
            end_utc=t0 + timedelta(hours=8),
        )
        assert standalone == report

    def test_empty_window_returns_typed_empty_df_and_full_gap(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 60)},
            {"part.00000.parquet": _make_funding_df([(t0, 0.0001, 93_500.0)])},
        )

        # Query a future day where 0 candles fall inside [start, end)
        q_start = datetime(2025, 2, 1, 0, 0, tzinfo=timezone.utc)
        q_end = datetime(2025, 2, 1, 4, 0, tzinfo=timezone.utc)
        res = resample_usdm(
            "BTCUSDT",
            "1h",
            q_start,
            q_end,
            kline_root=kline_root,
            funding_root=funding_root,
        )

        assert res.df.empty
        assert tuple(res.df.columns) == EXTENDED_RESAMPLE_COLUMNS
        assert res.df["close_ts_ms"].dtype == "int64"
        assert res.df["funding_rate"].dtype == "float64"
        assert res.gap_report.has_gaps is True
        assert res.gap_report.expected_bars == 4
        assert res.gap_report.actual_bars == 0
        assert res.gap_report.missing_bar_count == 4
        assert len(res.gap_report.gaps) == 1
        assert res.gap_report.gaps[0].missing_bars == 4

    def test_detect_missing_bar_gaps_flags_extra_source_1m_count(self) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(hours=2)
        bar0_close = 1735689600000 + 3_600_000
        bar1_close = bar0_close + 3_600_000
        df = pd.DataFrame(
            {
                "close_ts_ms": [bar0_close, bar1_close],
                "source_1m_count": [60, 61],
            }
        )

        report = detect_missing_bar_gaps(
            df,
            symbol="BTCUSDT",
            timeframe="1h",
            start_utc=t0,
            end_utc=t1,
        )
        assert report.has_gaps is True
        assert report.missing_bar_count == 0
        assert report.incomplete_bar_count == 1
        assert report.incomplete_close_ts_ms == (bar1_close,)


# ── kf3d CSV export & CLI tests ──────────────────────────────────────────────

class TestCsvExportAndCli:
    def test_kf3d_csv_export_exact_7_column_schema(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 120)},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc), 0.0001, 93_500.0)]
                )
            },
        )
        res = resample_usdm(
            "BTCUSDT",
            "1h",
            t0,
            t0 + timedelta(hours=2),
            kline_root=kline_root,
            funding_root=funding_root,
        )

        out_csv = tmp_path / "exports" / "candles_1h_BTC.csv"
        written = res.to_kf3d_csv(out_csv)
        assert written == out_csv
        assert out_csv.exists()

        lines = out_csv.read_text(encoding="utf-8").strip().splitlines()
        assert lines[0] == ",".join(KF3D_CSV_COLUMNS)
        assert len(lines) == 3  # header + 2 rows
        assert lines[1].startswith("1735693200000,")
        assert lines[2].startswith("1735696800000,")

        loaded = pd.read_csv(out_csv)
        assert list(loaded.columns) == list(KF3D_CSV_COLUMNS)
        assert loaded["close_ts_ms"].dtype == "int64"
        assert loaded["funding_rate"].tolist() == [pytest.approx(0.0001, abs=1e-12), 0.0]

        # Standalone export_kf3d_csv rejects missing columns
        with pytest.raises(ValueError, match="missing required columns"):
            export_kf3d_csv(pd.DataFrame({"close_ts_ms": [1]}), tmp_path / "bad.csv")

    def test_cli_local_export_and_fail_on_gaps(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 120, skip_minutes=set(range(60, 120)))},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc), 0.0001, 93_500.0)]
                )
            },
        )
        out_csv = tmp_path / "candles_1h_BTC.csv"

        # Without --fail-on-gaps: prints gap report, writes CSV, exits 0
        with pytest.raises(SystemExit) as exc_ok:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "1h",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                    "--kline-root",
                    str(kline_root),
                    "--funding-root",
                    str(funding_root),
                    "--output-csv",
                    str(out_csv),
                ]
            )
        assert exc_ok.value.code == 0
        out = capsys.readouterr().out
        assert "missing=1" in out
        assert out_csv.exists()

        # Extended format exports all USD-M aggregated columns
        out_ext_csv = tmp_path / "candles_1h_BTC_extended.csv"
        with pytest.raises(SystemExit) as exc_ext:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "1h",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                    "--kline-root",
                    str(kline_root),
                    "--funding-root",
                    str(funding_root),
                    "--format",
                    "extended",
                    "--output-csv",
                    str(out_ext_csv),
                ]
            )
        assert exc_ext.value.code == 0
        capsys.readouterr()
        ext_df = pd.read_csv(out_ext_csv)
        assert tuple(ext_df.columns) == EXTENDED_RESAMPLE_COLUMNS

        # With --fail-on-gaps: exits 1
        with pytest.raises(SystemExit) as exc_gap:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "1h",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                    "--kline-root",
                    str(kline_root),
                    "--funding-root",
                    str(funding_root),
                    "--fail-on-gaps",
                ]
            )
        assert exc_gap.value.code == 1
        assert "--fail-on-gaps" in capsys.readouterr().out

        # Invalid timeframe -> exits 1
        with pytest.raises(SystemExit) as exc_bad:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "5m",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                ]
            )
        assert exc_bad.value.code == 1
        assert "Unsupported timeframe" in capsys.readouterr().out

    def test_cli_fail_on_gaps_does_not_write_or_overwrite_output_csv(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 120, skip_minutes=set(range(60, 120)))},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc), 0.0001, 93_500.0)]
                )
            },
        )

        # Case A: new target CSV must NOT be created when --fail-on-gaps exits 1
        blocked_csv = tmp_path / "blocked_candles.csv"
        with pytest.raises(SystemExit) as exc_blocked:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "1h",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                    "--kline-root",
                    str(kline_root),
                    "--funding-root",
                    str(funding_root),
                    "--output-csv",
                    str(blocked_csv),
                    "--fail-on-gaps",
                ]
            )
        assert exc_blocked.value.code == 1
        out_blocked = capsys.readouterr().out
        assert "--fail-on-gaps" in out_blocked
        assert "Wrote" not in out_blocked
        assert not blocked_csv.exists()

        # Case B: pre-existing CSV must NOT be overwritten when --fail-on-gaps exits 1
        existing_csv = tmp_path / "existing_candles.csv"
        existing_csv.write_text("sentinel\n", encoding="utf-8")
        with pytest.raises(SystemExit) as exc_existing:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "1h",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                    "--kline-root",
                    str(kline_root),
                    "--funding-root",
                    str(funding_root),
                    "--output-csv",
                    str(existing_csv),
                    "--fail-on-gaps",
                ]
            )
        assert exc_existing.value.code == 1
        capsys.readouterr()
        assert existing_csv.read_text(encoding="utf-8") == "sentinel\n"

        # Case C: complete data with --fail-on-gaps writes CSV and exits 0
        clean_kline_root, clean_funding_root = _write_dataset(
            tmp_path / "clean",
            "BTCUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 120)},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc), 0.0001, 93_500.0)]
                )
            },
        )
        clean_csv = tmp_path / "clean_candles.csv"
        with pytest.raises(SystemExit) as exc_clean:
            run(
                [
                    "--symbol",
                    "BTCUSDT",
                    "--timeframe",
                    "1h",
                    "--start-utc",
                    "2025-01-01T00:00:00Z",
                    "--end-utc",
                    "2025-01-01T02:00:00Z",
                    "--kline-root",
                    str(clean_kline_root),
                    "--funding-root",
                    str(clean_funding_root),
                    "--output-csv",
                    str(clean_csv),
                    "--fail-on-gaps",
                ]
            )
        assert exc_clean.value.code == 0
        capsys.readouterr()
        assert clean_csv.exists()
        assert len(pd.read_csv(clean_csv)) == 2


# ── Mocked S3 routing tests (zero live S3 network I/O) ───────────────────────

class TestMockedS3Routing:
    def test_s3_mode_configures_duckdb_s3_and_builds_expected_s3_globs(self) -> None:
        captured_sql: list[str] = []
        fake_df = pd.DataFrame(
            {
                "open_ts_ms": [1735689600000],
                "close_ts_ms": [1735693200000],
                "open": [93576.0],
                "high": [93700.0],
                "low": [93510.0],
                "close": [93650.0],
                "volume": [1245.67],
                "quote_asset_volume": [116_600_000.0],
                "number_of_trades": [42_000],
                "taker_buy_base_asset_volume": [600.0],
                "taker_buy_quote_asset_volume": [56_000_000.0],
                "funding_rate": [0.0001],
                "funding_events": [1],
                "source_1m_count": [60],
            }
        )

        mock_con = MagicMock()

        def _fake_execute(sql: str) -> MagicMock:
            captured_sql.append(sql)
            res = MagicMock()
            res.df.return_value = fake_df
            return res

        mock_con.execute.side_effect = _fake_execute

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.duckdb.connect",
                return_value=mock_con,
            ) as mock_connect,
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.configure_duckdb_s3",
                side_effect=lambda c: c,
            ) as mock_cfg_s3,
        ):
            res = resample_usdm(
                "BTCUSDT",
                "1h",
                "2025-01-01T00:00:00Z",
                "2025-01-01T01:00:00Z",
                bucket="test-bucket",
            )

        mock_connect.assert_called_once_with()
        mock_cfg_s3.assert_called_once_with(mock_con)
        mock_con.close.assert_called_once()
        assert res.source == "s3"
        assert not res.gap_report.has_gaps
        assert int(res.df.iloc[0]["close_ts_ms"]) == 1735693200000

        query_sql = "\n".join(captured_sql)
        assert "SET TimeZone = 'UTC'" in query_sql
        assert (
            "s3://test-bucket/usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part.*.parquet"
            in query_sql
        )
        assert (
            "s3://test-bucket/usdm_perp_funding_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part.*.parquet"
            in query_sql
        )

    def test_s3_mode_end_to_end_via_redirected_globs_and_missing_files_error(
        self, tmp_path: Path
    ) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "SOLUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 60)},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 1, 0, 2, tzinfo=timezone.utc), 0.0002, 190.0)]
                )
            },
        )

        def _redirect_glob(bucket: str, root: str, exchange: str, symbol: str) -> str:
            assert bucket == "mock-bucket"
            local_root = kline_root if "1m" in root else funding_root
            return str(local_root / f"exchange={exchange}" / f"symbol={symbol}" / "part.*.parquet")

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.configure_duckdb_s3",
                side_effect=lambda c: c,
            ) as mock_cfg_s3,
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.get_s3_glob",
                side_effect=_redirect_glob,
            ),
        ):
            res = resample_usdm(
                "SOLUSDT",
                "1h",
                t0,
                t0 + timedelta(hours=1),
                bucket="mock-bucket",
            )
            mock_cfg_s3.assert_called_once()
            assert res.source == "s3"
            assert len(res.df) == 1
            assert res.df.iloc[0]["funding_rate"] == pytest.approx(0.0002, abs=1e-12)

            # Missing symbol on S3 translates DuckDB IOException -> FileNotFoundError
            with pytest.raises(FileNotFoundError, match="NOEXISTUSDT"):
                resample_usdm(
                    "NOEXISTUSDT",
                    "1h",
                    t0,
                    t0 + timedelta(hours=1),
                    bucket="mock-bucket",
                )

    def test_s3_require_funding_false_falls_back_when_no_funding_parts(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, _ = _write_dataset(
            tmp_path,
            "NEWCOINUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 60)},
            funding_parts=None,
        )
        local_kline_glob = str(
            kline_root / "exchange=BinanceUSDM" / "symbol=NEWCOINUSDT" / "part.*.parquet"
        )

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.configure_duckdb_s3",
                side_effect=lambda c: c,
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.count_parts_s3",
                return_value=0,
            ) as mock_count_parts,
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.get_s3_glob",
                return_value=local_kline_glob,
            ) as mock_get_glob,
        ):
            res = resample_usdm(
                "NEWCOINUSDT",
                "1h",
                t0,
                t0 + timedelta(hours=1),
                bucket="mock-bucket",
                require_funding=False,
            )

        mock_count_parts.assert_called_once_with(
            "mock-bucket", "usdm_perp_funding_v3.parquet", "BinanceUSDM", "NEWCOINUSDT"
        )
        mock_get_glob.assert_called_once_with(
            "mock-bucket", "usdm_perp_1m_v3.parquet", "BinanceUSDM", "NEWCOINUSDT"
        )
        assert res.source == "s3"
        assert len(res.df) == 1
        assert res.df["funding_rate"].tolist() == [0.0]
        assert res.df["funding_events"].tolist() == [0]

    def test_s3_require_funding_false_reads_funding_when_parts_exist(self, tmp_path: Path) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        kline_root, funding_root = _write_dataset(
            tmp_path,
            "SOLUSDT",
            {"part.00000.parquet": _make_1m_kline_df(t0, 60)},
            {
                "part.00000.parquet": _make_funding_df(
                    [(datetime(2025, 1, 1, 1, 0, 1, tzinfo=timezone.utc), 0.0003, 190.0)]
                )
            },
        )

        def _redirect_glob(bucket: str, root: str, exchange: str, symbol: str) -> str:
            local_root = kline_root if "1m" in root else funding_root
            return str(local_root / f"exchange={exchange}" / f"symbol={symbol}" / "part.*.parquet")

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.configure_duckdb_s3",
                side_effect=lambda c: c,
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.count_parts_s3",
                return_value=1,
            ) as mock_count_parts,
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.get_s3_glob",
                side_effect=_redirect_glob,
            ),
        ):
            res = resample_usdm(
                "SOLUSDT",
                "1h",
                t0,
                t0 + timedelta(hours=1),
                bucket="mock-bucket",
                require_funding=False,
            )

        mock_count_parts.assert_called_once_with(
            "mock-bucket", "usdm_perp_funding_v3.parquet", "BinanceUSDM", "SOLUSDT"
        )
        assert res.df.iloc[0]["funding_rate"] == pytest.approx(0.0003, abs=1e-12)
        assert int(res.df.iloc[0]["funding_events"]) == 1

    def test_s3_require_funding_false_propagates_s3_errors(self) -> None:
        t0 = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.usdm_resample.count_parts_s3",
                side_effect=RuntimeError("S3 timeout"),
            ),
            pytest.raises(RuntimeError, match="S3 timeout"),
        ):
            resample_usdm(
                "BTCUSDT",
                "1h",
                t0,
                t0 + timedelta(hours=1),
                bucket="mock-bucket",
                require_funding=False,
            )
