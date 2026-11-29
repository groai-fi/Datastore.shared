"""
DuckDB-backed Binance USD-M Perpetual 1m klines + summed-funding resampler.

Reads Hive-partitioned Parquet v3 datasets (local directories or S3 via DuckDB
``httpfs``) for ``usdm_perp_1m_v3.parquet`` and ``usdm_perp_funding_v3.parquet``,
aggregates ``1m`` candles into aligned ``15m``, ``1h``, ``4h``, or ``1d`` bars over
an explicit global UTC window ``[start_utc, end_utc)``, snaps jittered Binance
``fundingTime`` timestamps into ``(bar_open, bar_close]`` and joins ``SUM(funding_rate)``
(``0.0`` when no settlement occurs), and reports missing or incomplete bars explicitly.

Usage (installed CLI):
    # Local Parquet v3 directories -> kf3d 7-column CSV
    binance-resample-usdm \\
        --symbol BTCUSDT --timeframe 1h \\
        --start-utc 2025-01-01T00:00:00Z --end-utc 2026-11-28T00:00:00Z \\
        --kline-root /data/usdm_perp_1m_v3.parquet \\
        --funding-root /data/usdm_perp_funding_v3.parquet \\
        --output-csv candles_1h_BTC.csv

    # S3 Parquet v3 bucket -> kf3d 7-column CSV
    binance-resample-usdm \\
        --symbol BTCUSDT --timeframe 1h \\
        --start-utc 2025-01-01T00:00:00Z --end-utc 2026-11-28T00:00:00Z \\
        --bucket my-bucket \\
        --output-csv candles_1h_BTC.csv

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.usdm_resample --help
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    _sql_quote,
    _validate_bucket,
    configure_duckdb_s3,
    count_parts_s3,
    get_s3_glob,
    validate_s3_root,
    validate_s3_segment,
)
from groai_fi_datastore_shared.Binance.cli.shared import (
    normalize_target_root,
    validate_usdm_funding_target,
    validate_usdm_kline_target,
)
from groai_fi_datastore_shared.Binance.utils import readable_error

# ── Constants ────────────────────────────────────────────────────────────────

SUPPORTED_TIMEFRAMES: tuple[str, ...] = ("15m", "1h", "4h", "1d")

TIMEFRAME_DURATION_MS: dict[str, int] = {
    "15m": 15 * 60 * 1_000,
    "1h": 60 * 60 * 1_000,
    "4h": 4 * 60 * 60 * 1_000,
    "1d": 24 * 60 * 60 * 1_000,
}

TIMEFRAME_DUCKDB_INTERVAL: dict[str, str] = {
    "15m": "15 minutes",
    "1h": "1 hour",
    "4h": "4 hours",
    "1d": "1 day",
}

DEFAULT_EXCHANGE: str = "BinanceUSDM"
DEFAULT_KLINE_ROOT: str = "usdm_perp_1m_v3.parquet"
DEFAULT_FUNDING_ROOT: str = "usdm_perp_funding_v3.parquet"
DEFAULT_FUNDING_JITTER_MS: int = 5_000
MAX_FUNDING_JITTER_MS: int = 59_999

KF3D_CSV_COLUMNS: tuple[str, ...] = (
    "close_ts_ms",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "funding_rate",
)

EXTENDED_RESAMPLE_COLUMNS: tuple[str, ...] = (
    "open_ts_ms",
    "close_ts_ms",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
    "funding_rate",
    "funding_events",
    "source_1m_count",
)

_INT64_COLUMNS: tuple[str, ...] = (
    "open_ts_ms",
    "close_ts_ms",
    "number_of_trades",
    "funding_events",
    "source_1m_count",
)

_FLOAT64_COLUMNS: tuple[str, ...] = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_asset_volume",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
    "funding_rate",
)

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_PART_ID_REGEX = r"part\.(\d+)\.parquet$"
_ISO_TZ_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})"
    r"[Tt ]"
    r"(?P<hm>\d{2}:\d{2})"
    r"(?::(?P<sec>\d{2})(?:\.(?P<frac>\d{1,6}))?)?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})$"
)


# ── Result dataclasses ───────────────────────────────────────────────────────

@dataclass(frozen=True)
class MissingBarGap:
    """Contiguous run of completely missing resampled bars."""

    start_close_ts_ms: int
    end_close_ts_ms: int
    missing_bars: int
    start_open_utc: datetime
    end_close_utc: datetime


@dataclass(frozen=True)
class GapReport:
    """Completeness report across an explicit global UTC resample window."""

    symbol: str
    timeframe: str
    start_utc: datetime
    end_utc: datetime
    expected_bars: int
    actual_bars: int
    missing_bar_count: int
    incomplete_bar_count: int
    incomplete_close_ts_ms: tuple[int, ...]
    missing_close_ts_ms: tuple[int, ...]
    gaps: tuple[MissingBarGap, ...]

    @property
    def has_gaps(self) -> bool:
        """Return True if any expected bar is missing or lacks all 1m sub-candles."""
        return self.missing_bar_count > 0 or self.incomplete_bar_count > 0

    def summary(self) -> str:
        """Return a concise single-line completeness summary."""
        base = (
            f"{self.symbol} {self.timeframe} "
            f"[{self.start_utc.isoformat()}, {self.end_utc.isoformat()}): "
            f"{self.actual_bars}/{self.expected_bars} bars"
        )
        if not self.has_gaps:
            return f"{base} (complete: 0 missing, 0 incomplete)"
        return (
            f"{base} (missing={self.missing_bar_count} across {len(self.gaps)} gap(s), "
            f"incomplete={self.incomplete_bar_count})"
        )


@dataclass(frozen=True)
class ResampleResult:
    """Resampled USD-M bars paired with explicit gap-detection metadata."""

    df: pd.DataFrame
    gap_report: GapReport
    symbol: str
    timeframe: str
    start_utc: datetime
    end_utc: datetime
    source: str

    def to_kf3d_df(self) -> pd.DataFrame:
        """Return the 7-column DataFrame matching kf3d candles_<tf>_<SYM>.csv."""
        out = self.df.loc[:, list(KF3D_CSV_COLUMNS)].copy()
        out["close_ts_ms"] = out["close_ts_ms"].astype("int64")
        for col in KF3D_CSV_COLUMNS[1:]:
            out[col] = out[col].astype("float64")
        return out

    def to_kf3d_csv(self, dest_path: str | Path) -> Path:
        """Atomically export the 7-column kf3d CSV schema."""
        return export_kf3d_csv(self.df, dest_path)


# ── Validation & timestamp helpers ───────────────────────────────────────────

def _dt_to_epoch_us(dt: datetime) -> int:
    """Convert a UTC-aware datetime to exact integer Unix epoch microseconds."""
    delta = dt.astimezone(timezone.utc) - _EPOCH_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _ms_to_utc_dt(ts_ms: int) -> datetime:
    """Convert integer Unix epoch milliseconds to a UTC-aware datetime."""
    return _EPOCH_UTC + timedelta(milliseconds=int(ts_ms))


def validate_timeframe(timeframe: str) -> str:
    """Validate that timeframe is one of ('15m', '1h', '4h', '1d')."""
    if not isinstance(timeframe, str) or timeframe not in TIMEFRAME_DURATION_MS:
        raise ValueError(
            f"Unsupported timeframe {timeframe!r}. "
            f"Supported timeframes: {', '.join(SUPPORTED_TIMEFRAMES)}."
        )
    return timeframe


def validate_funding_jitter_ms(funding_jitter_ms: int, timeframe: str) -> int:
    """Validate non-negative integer funding jitter tolerance in milliseconds."""
    validate_timeframe(timeframe)
    if isinstance(funding_jitter_ms, bool) or not isinstance(funding_jitter_ms, int):
        raise ValueError(
            f"funding_jitter_ms must be an integer >= 0, got {funding_jitter_ms!r}."
        )
    if funding_jitter_ms < 0 or funding_jitter_ms > MAX_FUNDING_JITTER_MS:
        raise ValueError(
            f"funding_jitter_ms must be between 0 and {MAX_FUNDING_JITTER_MS} ms, "
            f"got {funding_jitter_ms}."
        )
    return funding_jitter_ms


def parse_utc_timestamp(
    value: datetime | str,
    *,
    field_name: str = "timestamp",
) -> datetime:
    """
    Parse a timezone-aware datetime or ISO-8601 string into a UTC datetime.

    Rejects naive datetimes, date-only strings without explicit timezone, and
    unparseable values so callers never suffer silent local-timezone drift.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(
                f"Invalid {field_name}: naive datetime {value!r} is not allowed; "
                "provide an explicit timezone (e.g. timezone.utc)."
            )
        dt = value.to_pydatetime() if isinstance(value, pd.Timestamp) else value
        return dt.astimezone(timezone.utc)

    if not isinstance(value, str):
        raise ValueError(
            f"Invalid {field_name} {value!r}: expected timezone-aware datetime or ISO-8601 UTC string."
        )

    text = value.strip()
    if not text:
        raise ValueError(f"Invalid {field_name}: timestamp string must not be empty.")

    match = _ISO_TZ_RE.fullmatch(text)
    if match is None:
        raise ValueError(
            f"Invalid {field_name} {value!r}: expected ISO-8601 timestamp with explicit timezone "
            "(e.g. '2025-01-01T00:00:00Z' or '2025-01-01T00:00:00+00:00')."
        )

    base = f"{match.group('date')}T{match.group('hm')}"
    if match.group("sec") is not None:
        base += f":{match.group('sec')}"
        frac = match.group("frac")
        if frac is not None:
            base += f".{frac.ljust(6, '0')}"

    tz_part = match.group("tz")
    if tz_part in ("Z", "z"):
        tz_part = "+00:00"

    try:
        dt = datetime.fromisoformat(base + tz_part)
    except ValueError as exc:
        raise ValueError(
            f"Invalid {field_name} {value!r}: unparseable ISO-8601 timestamp."
        ) from exc

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(
            f"Invalid {field_name} {value!r}: explicit timezone offset is required."
        )
    return dt.astimezone(timezone.utc)


def validate_utc_window(
    start_utc: datetime | str,
    end_utc: datetime | str,
    timeframe: str,
) -> tuple[datetime, datetime, int, int]:
    """
    Validate ``[start_utc, end_utc)`` and compute aligned complete-bar bounds.

    Returns ``(start_dt, end_dt, first_open_ms, last_close_ms)`` where every
    emitted bar satisfies ``start_dt <= bar_open < bar_close <= end_dt``.
    """
    tf = validate_timeframe(timeframe)
    start_dt = parse_utc_timestamp(start_utc, field_name="start_utc")
    end_dt = parse_utc_timestamp(end_utc, field_name="end_utc")

    if start_dt >= end_dt:
        raise ValueError(
            f"Invalid UTC window: start_utc ({start_dt.isoformat()}) must be strictly earlier "
            f"than end_utc ({end_dt.isoformat()})."
        )

    bar_ms = TIMEFRAME_DURATION_MS[tf]
    bar_us = bar_ms * 1_000
    start_us = _dt_to_epoch_us(start_dt)
    end_us = _dt_to_epoch_us(end_dt)

    first_open_us = ((start_us + bar_us - 1) // bar_us) * bar_us
    last_close_us = (end_us // bar_us) * bar_us

    first_open_ms = first_open_us // 1_000
    last_close_ms = last_close_us // 1_000

    if first_open_ms >= last_close_ms:
        raise ValueError(
            f"Invalid UTC window [{start_dt.isoformat()}, {end_dt.isoformat()}) for timeframe "
            f"{tf!r}: contains 0 complete {tf} bars."
        )

    return start_dt, end_dt, first_open_ms, last_close_ms


# ── Gap detection ────────────────────────────────────────────────────────────

def detect_missing_bar_gaps(
    df: pd.DataFrame,
    *,
    symbol: str,
    timeframe: str,
    start_utc: datetime | str,
    end_utc: datetime | str,
) -> GapReport:
    """
    Compare observed resampled bars against the expected UTC bar grid.

    Detects both completely absent bars (grouped into contiguous ``MissingBarGap``
    runs) and anomalous bars whose ``source_1m_count`` does not match the
    expected 1m candle count for ``timeframe``.
    """
    start_dt, end_dt, first_open_ms, last_close_ms = validate_utc_window(
        start_utc, end_utc, timeframe
    )
    bar_ms = TIMEFRAME_DURATION_MS[timeframe]
    expected_1m_per_bar = bar_ms // 60_000
    expected_bars = (last_close_ms - first_open_ms) // bar_ms

    if "close_ts_ms" not in df.columns:
        raise ValueError("DataFrame is missing required 'close_ts_ms' column for gap detection.")

    first_close_ms = first_open_ms + bar_ms
    observed_raw = [int(ts) for ts in df["close_ts_ms"].tolist()]
    if len(observed_raw) != len(set(observed_raw)):
        raise ValueError(f"Duplicate close_ts_ms detected in resampled bars for {symbol} ({timeframe}).")

    observed_set = set(observed_raw)
    for ts in observed_raw:
        if ts < first_close_ms or ts > last_close_ms or (ts - first_close_ms) % bar_ms != 0:
            raise ValueError(
                f"Observed close_ts_ms={ts} falls outside expected {timeframe} grid "
                f"[{first_close_ms}, {last_close_ms}]."
            )

    missing_list: list[int] = [
        ts
        for ts in range(first_close_ms, last_close_ms + 1, bar_ms)
        if ts not in observed_set
    ]

    gaps: list[MissingBarGap] = []
    if missing_list:
        run_start = missing_list[0]
        run_prev = missing_list[0]
        run_count = 1
        for ts in missing_list[1:]:
            if ts == run_prev + bar_ms:
                run_prev = ts
                run_count += 1
            else:
                gaps.append(
                    MissingBarGap(
                        start_close_ts_ms=run_start,
                        end_close_ts_ms=run_prev,
                        missing_bars=run_count,
                        start_open_utc=_ms_to_utc_dt(run_start - bar_ms),
                        end_close_utc=_ms_to_utc_dt(run_prev),
                    )
                )
                run_start = ts
                run_prev = ts
                run_count = 1
        gaps.append(
            MissingBarGap(
                start_close_ts_ms=run_start,
                end_close_ts_ms=run_prev,
                missing_bars=run_count,
                start_open_utc=_ms_to_utc_dt(run_start - bar_ms),
                end_close_utc=_ms_to_utc_dt(run_prev),
            )
        )

    incomplete_close: list[int] = []
    if "source_1m_count" in df.columns and not df.empty:
        incomplete_mask = df["source_1m_count"].astype("int64") != expected_1m_per_bar
        incomplete_close = sorted(int(ts) for ts in df.loc[incomplete_mask, "close_ts_ms"].tolist())

    return GapReport(
        symbol=symbol,
        timeframe=timeframe,
        start_utc=start_dt,
        end_utc=end_dt,
        expected_bars=expected_bars,
        actual_bars=len(observed_raw),
        missing_bar_count=len(missing_list),
        incomplete_bar_count=len(incomplete_close),
        incomplete_close_ts_ms=tuple(incomplete_close),
        missing_close_ts_ms=tuple(missing_list),
        gaps=tuple(gaps),
    )


# ── DuckDB SQL builder & execution ───────────────────────────────────────────

def build_resample_sql(
    *,
    kline_glob: str,
    funding_glob: str | None,
    timeframe: str,
    first_open_ms: int,
    last_close_ms: int,
    funding_jitter_ms: int = DEFAULT_FUNDING_JITTER_MS,
) -> str:
    """
    Build the DuckDB SQL query that resamples 1m USD-M klines and joins summed funding.

    Assumes the DuckDB session has ``TimeZone = 'UTC'``.
    Funding timestamps within ``±funding_jitter_ms`` of bar boundaries are snapped into
    ``(bar_open, bar_close]`` via:
        ``time_bucket(INTERVAL '<tf>', date - INTERVAL '<jitter> ms' - INTERVAL '1 us')``
    and aggregated with ``SUM(funding_rate)`` (never ``AVG`` or ``LAST``).
    """
    tf = validate_timeframe(timeframe)
    jitter = validate_funding_jitter_ms(funding_jitter_ms, tf)
    bar_ms = TIMEFRAME_DURATION_MS[tf]
    duckdb_interval = TIMEFRAME_DUCKDB_INTERVAL[tf]

    first_open_iso = _ms_to_utc_dt(first_open_ms).isoformat()
    last_close_iso = _ms_to_utc_dt(last_close_ms).isoformat()

    kline_cte = f"""
        raw_klines AS (
            SELECT
                date,
                open,
                high,
                low,
                close,
                volume,
                quote_asset_volume,
                number_of_trades,
                taker_buy_base_asset_volume,
                taker_buy_quote_asset_volume,
                ROW_NUMBER() OVER (
                    PARTITION BY date
                    ORDER BY
                        COALESCE(
                            TRY_CAST(regexp_extract(filename, {_sql_quote(_PART_ID_REGEX)}, 1) AS BIGINT),
                            -1
                        ) DESC,
                        filename DESC
                ) AS _rn
            FROM read_parquet({_sql_quote(kline_glob)}, union_by_name=true, filename=true)
            WHERE date >= TIMESTAMPTZ {_sql_quote(first_open_iso)}
              AND date < TIMESTAMPTZ {_sql_quote(last_close_iso)}
        ),
        dedup_klines AS (
            SELECT *
            FROM raw_klines
            WHERE _rn = 1
        ),
        bars AS (
            SELECT
                time_bucket(INTERVAL {_sql_quote(duckdb_interval)}, date) AS bar_open,
                FIRST(open ORDER BY date) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close ORDER BY date) AS close,
                SUM(volume) AS volume,
                SUM(quote_asset_volume) AS quote_asset_volume,
                CAST(SUM(number_of_trades) AS BIGINT) AS number_of_trades,
                SUM(taker_buy_base_asset_volume) AS taker_buy_base_asset_volume,
                SUM(taker_buy_quote_asset_volume) AS taker_buy_quote_asset_volume,
                CAST(COUNT(*) AS BIGINT) AS source_1m_count
            FROM dedup_klines
            GROUP BY bar_open
        )
    """

    if funding_glob is not None:
        funding_scan_start_iso = _ms_to_utc_dt(first_open_ms - jitter).isoformat()
        funding_scan_end_iso = _ms_to_utc_dt(last_close_ms + jitter).isoformat()
        funding_ctes = f""",
        raw_funding AS (
            SELECT
                date,
                funding_rate,
                ROW_NUMBER() OVER (
                    PARTITION BY date
                    ORDER BY
                        COALESCE(
                            TRY_CAST(regexp_extract(filename, {_sql_quote(_PART_ID_REGEX)}, 1) AS BIGINT),
                            -1
                        ) DESC,
                        filename DESC
                ) AS _rn
            FROM read_parquet({_sql_quote(funding_glob)}, union_by_name=true, filename=true)
            WHERE date >= TIMESTAMPTZ {_sql_quote(funding_scan_start_iso)}
              AND date <= TIMESTAMPTZ {_sql_quote(funding_scan_end_iso)}
        ),
        funding_bars AS (
            SELECT
                time_bucket(
                    INTERVAL {_sql_quote(duckdb_interval)},
                    date - INTERVAL '{jitter} milliseconds' - INTERVAL '1 microsecond'
                ) AS bar_open,
                SUM(funding_rate) AS funding_rate,
                CAST(COUNT(*) AS BIGINT) AS funding_events
            FROM raw_funding
            WHERE _rn = 1
            GROUP BY bar_open
        )
        """
        funding_select = """
            CASE WHEN f.bar_open IS NULL THEN 0.0 ELSE f.funding_rate END AS funding_rate,
            COALESCE(f.funding_events, CAST(0 AS BIGINT)) AS funding_events,
        """
        funding_join = "LEFT JOIN funding_bars f ON b.bar_open = f.bar_open"
    else:
        funding_ctes = ""
        funding_select = """
            CAST(0.0 AS DOUBLE) AS funding_rate,
            CAST(0 AS BIGINT) AS funding_events,
        """
        funding_join = ""

    return f"""
        WITH {kline_cte}{funding_ctes}
        SELECT
            CAST(epoch_ms(b.bar_open) AS BIGINT) AS open_ts_ms,
            CAST(epoch_ms(b.bar_open) + {bar_ms} AS BIGINT) AS close_ts_ms,
            b.open,
            b.high,
            b.low,
            b.close,
            b.volume,
            b.quote_asset_volume,
            b.number_of_trades,
            b.taker_buy_base_asset_volume,
            b.taker_buy_quote_asset_volume,
            {funding_select}
            b.source_1m_count
        FROM bars b
        {funding_join}
        WHERE b.bar_open >= TIMESTAMPTZ {_sql_quote(first_open_iso)}
          AND b.bar_open < TIMESTAMPTZ {_sql_quote(last_close_iso)}
        ORDER BY close_ts_ms ASC
    """


def _normalize_result_df(df: pd.DataFrame) -> pd.DataFrame:
    """Enforce canonical column ordering and int64/float64 dtypes (including empty frames)."""
    if df.empty:
        data: dict[str, pd.Series] = {}
        for col in EXTENDED_RESAMPLE_COLUMNS:
            dtype = "int64" if col in _INT64_COLUMNS else "float64"
            data[col] = pd.Series(dtype=dtype)
        return pd.DataFrame(data)

    out = df.loc[:, list(EXTENDED_RESAMPLE_COLUMNS)].reset_index(drop=True)
    for col in _INT64_COLUMNS:
        out[col] = out[col].astype("int64")
    for col in _FLOAT64_COLUMNS:
        out[col] = out[col].astype("float64")
    return out


def resample_usdm(
    symbol: str,
    timeframe: str,
    start_utc: datetime | str,
    end_utc: datetime | str,
    *,
    kline_root: str | Path = DEFAULT_KLINE_ROOT,
    funding_root: str | Path | None = DEFAULT_FUNDING_ROOT,
    bucket: str | None = None,
    exchange: str = DEFAULT_EXCHANGE,
    funding_jitter_ms: int = DEFAULT_FUNDING_JITTER_MS,
    require_funding: bool = True,
    con: Any = None,
) -> ResampleResult:
    """
    Resample Binance USD-M Perpetual ``1m`` klines + summed funding rates via DuckDB.

    Parameters
    ----------
    symbol : str
        USD-M Perpetual symbol (e.g. ``"BTCUSDT"``).
    timeframe : str
        Target bar timeframe: ``"15m"``, ``"1h"``, ``"4h"``, or ``"1d"``.
    start_utc, end_utc : datetime | str
        Explicit global UTC window ``[start_utc, end_utc)``. Must be timezone-aware
        datetimes or ISO-8601 strings with explicit timezone (``Z`` or ``±HH:MM``).
    kline_root : str | Path
        Local directory or S3 root prefix for ``usdm_perp_1m_v3.parquet``.
    funding_root : str | Path | None
        Local directory or S3 root prefix for ``usdm_perp_funding_v3.parquet``.
        May be ``None`` only when ``require_funding=False``.
    bucket : str | None
        When provided, read Parquet v3 datasets from S3 via ``configure_duckdb_s3``.
        When ``None``, read from local Parquet v3 directories.
    exchange : str
        Hive exchange partition label (default: ``"BinanceUSDM"``).
    funding_jitter_ms : int
        Boundary snapping tolerance in milliseconds around settlement timestamps
        (default: ``5000``, i.e. ±5s).
    require_funding : bool
        When ``True`` (default), fail fast if funding Parquet files are missing for
        ``symbol`` rather than silently emitting all-zero ``funding_rate``.
    con : duckdb.DuckDBPyConnection | None
        Optional caller-managed DuckDB connection (not closed by this function).
    """
    tf = validate_timeframe(timeframe)
    jitter = validate_funding_jitter_ms(funding_jitter_ms, tf)
    validate_s3_segment(exchange, "exchange")
    validate_s3_segment(symbol, "symbol")
    start_dt, end_dt, first_open_ms, last_close_ms = validate_utc_window(
        start_utc, end_utc, tf
    )

    kline_root_str = str(kline_root)
    validate_usdm_kline_target(exchange, kline_root_str, "binance-resample-usdm")

    if funding_root is None:
        if require_funding:
            raise ValueError(
                "funding_root cannot be None when require_funding=True."
            )
        funding_root_str: str | None = None
    else:
        funding_root_str = str(funding_root)
        validate_usdm_funding_target(exchange, funding_root_str, "binance-resample-usdm")
        if normalize_target_root(kline_root_str) == normalize_target_root(funding_root_str):
            raise ValueError(
                "kline_root and funding_root must be distinct dataset roots "
                f"(both normalized to {normalize_target_root(kline_root_str)!r})."
            )

    source: str
    kline_glob: str
    funding_glob: str | None

    if bucket is not None:
        _validate_bucket(bucket)
        validate_s3_root(kline_root_str)
        kline_glob = get_s3_glob(bucket, kline_root_str, exchange, symbol)
        if funding_root_str is not None:
            validate_s3_root(funding_root_str)
            if not require_funding and count_parts_s3(bucket, funding_root_str, exchange, symbol) == 0:
                funding_glob = None
            else:
                funding_glob = get_s3_glob(bucket, funding_root_str, exchange, symbol)
        else:
            funding_glob = None
        source = "s3"
    else:
        kline_dir = Path(kline_root_str).expanduser() / f"exchange={exchange}" / f"symbol={symbol}"
        kline_parts = sorted(kline_dir.glob("part.*.parquet"))
        if not kline_parts:
            raise FileNotFoundError(
                f"No USD-M 1m kline part.*.parquet files found under {kline_dir}."
            )
        kline_glob = str(kline_dir / "part.*.parquet")

        if funding_root_str is not None:
            funding_dir = (
                Path(funding_root_str).expanduser() / f"exchange={exchange}" / f"symbol={symbol}"
            )
            funding_parts = sorted(funding_dir.glob("part.*.parquet"))
            if not funding_parts:
                if require_funding:
                    raise FileNotFoundError(
                        f"No USD-M funding part.*.parquet files found under {funding_dir}."
                    )
                funding_glob = None
            else:
                funding_glob = str(funding_dir / "part.*.parquet")
        else:
            funding_glob = None
        source = "local"

    sql = build_resample_sql(
        kline_glob=kline_glob,
        funding_glob=funding_glob,
        timeframe=tf,
        first_open_ms=first_open_ms,
        last_close_ms=last_close_ms,
        funding_jitter_ms=jitter,
    )

    owns_con = con is None
    if owns_con:
        active_con = configure_duckdb_s3(duckdb.connect()) if source == "s3" else duckdb.connect()
    else:
        active_con = con

    prev_tz: str | None = None
    try:
        if not owns_con:
            tz_row = active_con.execute("SELECT current_setting('TimeZone')").fetchone()
            if tz_row and isinstance(tz_row[0], str):
                prev_tz = tz_row[0]
        active_con.execute("SET TimeZone = 'UTC'")
        try:
            raw_df = active_con.execute(sql).df()
        except duckdb.IOException as exc:
            if "no files found" in str(exc).lower():
                raise FileNotFoundError(
                    f"No Parquet files found for {symbol} ({exchange}) at "
                    f"kline_glob={kline_glob!r}, funding_glob={funding_glob!r}: {exc}"
                ) from exc
            raise
    finally:
        if owns_con:
            active_con.close()
        elif prev_tz is not None and prev_tz != "UTC":
            active_con.execute(f"SET TimeZone = {_sql_quote(prev_tz)}")

    result_df = _normalize_result_df(raw_df)
    gap_report = detect_missing_bar_gaps(
        result_df,
        symbol=symbol,
        timeframe=tf,
        start_utc=start_dt,
        end_utc=end_dt,
    )

    return ResampleResult(
        df=result_df,
        gap_report=gap_report,
        symbol=symbol,
        timeframe=tf,
        start_utc=start_dt,
        end_utc=end_dt,
        source=source,
    )


# ── CSV export helpers ───────────────────────────────────────────────────────

def _atomic_write_csv(df: pd.DataFrame, dest_path: str | Path) -> Path:
    """Atomically write a DataFrame to CSV via a sibling temp file + os.replace."""
    target = Path(dest_path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)

    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=str(target.parent),
    )
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        df.to_csv(tmp_path, index=False)
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    return target


def export_kf3d_csv(df: pd.DataFrame, dest_path: str | Path) -> Path:
    """
    Export resampled bars to the exact 7-column ``aiartinc/kf3d-ou-stat-arb-cpp`` CSV schema:
        ``close_ts_ms,open,high,low,close,volume,funding_rate``
    """
    missing = [col for col in KF3D_CSV_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(
            f"Cannot export kf3d CSV: DataFrame missing required columns {missing}."
        )
    out = df.loc[:, list(KF3D_CSV_COLUMNS)].copy()
    out["close_ts_ms"] = out["close_ts_ms"].astype("int64")
    for col in KF3D_CSV_COLUMNS[1:]:
        out[col] = out[col].astype("float64")
    return _atomic_write_csv(out, dest_path)


# ── CLI argument parsing & entry point ───────────────────────────────────────

def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Resample Binance USD-M Perpetual 1m klines + summed funding rates "
            "into aligned 15m/1h/4h/1d bars via DuckDB."
        )
    )
    parser.add_argument(
        "--symbol",
        type=str,
        required=True,
        help="USD-M Perpetual symbol (e.g. BTCUSDT)",
    )
    parser.add_argument(
        "--timeframe",
        type=str,
        required=True,
        help="Target bar timeframe: 15m, 1h, 4h, or 1d",
    )
    parser.add_argument(
        "--start-utc",
        type=str,
        required=True,
        help="Global UTC window start (inclusive), ISO-8601 with timezone (e.g. 2025-01-01T00:00:00Z)",
    )
    parser.add_argument(
        "--end-utc",
        type=str,
        required=True,
        help="Global UTC window end (exclusive), ISO-8601 with timezone (e.g. 2026-11-28T00:00:00Z)",
    )
    parser.add_argument(
        "--bucket",
        type=str,
        default=None,
        help="Optional S3 bucket name (when omitted, reads from local Parquet v3 directories)",
    )
    parser.add_argument(
        "--kline-root",
        type=str,
        default=DEFAULT_KLINE_ROOT,
        help=f"Local dir or S3 root prefix for USD-M 1m klines (default: {DEFAULT_KLINE_ROOT})",
    )
    parser.add_argument(
        "--funding-root",
        type=str,
        default=DEFAULT_FUNDING_ROOT,
        help=f"Local dir or S3 root prefix for USD-M funding rates (default: {DEFAULT_FUNDING_ROOT})",
    )
    parser.add_argument(
        "--exchange",
        type=str,
        default=DEFAULT_EXCHANGE,
        help=f"Exchange partition label (default: {DEFAULT_EXCHANGE})",
    )
    parser.add_argument(
        "--funding-jitter-ms",
        type=int,
        default=DEFAULT_FUNDING_JITTER_MS,
        help=f"Settlement boundary snapping tolerance in ms (default: {DEFAULT_FUNDING_JITTER_MS})",
    )
    parser.add_argument(
        "--output-csv",
        type=str,
        default=None,
        help="Optional output CSV path (e.g. candles_1h_BTC.csv)",
    )
    parser.add_argument(
        "--format",
        choices=("kf3d", "extended"),
        default="kf3d",
        help="CSV column format: 'kf3d' (7 columns) or 'extended' (all USD-M columns) (default: kf3d)",
    )
    parser.add_argument(
        "--fail-on-gaps",
        action="store_true",
        help="Exit non-zero if any missing or incomplete bars are detected",
    )
    return parser.parse_args(argv)


def run(argv: Sequence[str] | None = None) -> None:
    """Main entry point (registered as `binance-resample-usdm` CLI)."""
    args = parse_arguments(argv)

    try:
        result = resample_usdm(
            symbol=args.symbol,
            timeframe=args.timeframe,
            start_utc=args.start_utc,
            end_utc=args.end_utc,
            kline_root=args.kline_root,
            funding_root=args.funding_root,
            bucket=args.bucket,
            exchange=args.exchange,
            funding_jitter_ms=args.funding_jitter_ms,
        )
    except Exception as exc:
        err = readable_error(exc, __file__)
        print(f"Error: {err}")
        sys.exit(1)

    report = result.gap_report
    print(report.summary())
    if report.gaps:
        print(f"  Missing-bar gaps ({len(report.gaps)}):")
        for gap in report.gaps[:20]:
            print(
                f"    {gap.start_open_utc.isoformat()} -> {gap.end_close_utc.isoformat()} "
                f"({gap.missing_bars} bar(s), close_ts_ms={gap.start_close_ts_ms}..{gap.end_close_ts_ms})"
            )
        if len(report.gaps) > 20:
            print(f"    ... and {len(report.gaps) - 20} more gap(s)")
    if report.incomplete_close_ts_ms:
        preview = ", ".join(str(ts) for ts in report.incomplete_close_ts_ms[:10])
        suffix = (
            f" ... (+{len(report.incomplete_close_ts_ms) - 10} more)"
            if len(report.incomplete_close_ts_ms) > 10
            else ""
        )
        print(f"  Incomplete bars (close_ts_ms): {preview}{suffix}")

    if args.fail_on_gaps and report.has_gaps:
        print("Error: Missing or incomplete bars detected (--fail-on-gaps).")
        sys.exit(1)

    if args.output_csv is not None:
        try:
            if args.format == "kf3d":
                out_path = result.to_kf3d_csv(args.output_csv)
            else:
                out_path = _atomic_write_csv(result.df, args.output_csv)
            print(f"Wrote {len(result.df)} row(s) ({args.format}) -> {out_path}")
        except Exception as exc:
            err = readable_error(exc, __file__)
            print(f"Error: Failed to write CSV {args.output_csv}: {err}")
            sys.exit(1)

    sys.exit(0)


if __name__ == "__main__":
    run()
