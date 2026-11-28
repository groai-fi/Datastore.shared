"""Pure-API downloaders for Binance USD-M Futures klines and funding rates."""
from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

import pandas as pd
from binance.client import Client as BinanceAPI

from . import schema

_client: Optional[BinanceAPI] = None

_INTERVAL_DELTAS = {
    "1m": timedelta(minutes=1),
    "3m": timedelta(minutes=3),
    "5m": timedelta(minutes=5),
    "15m": timedelta(minutes=15),
    "30m": timedelta(minutes=30),
    "1h": timedelta(hours=1),
    "2h": timedelta(hours=2),
    "4h": timedelta(hours=4),
    "6h": timedelta(hours=6),
    "8h": timedelta(hours=8),
    "12h": timedelta(hours=12),
    "1d": timedelta(days=1),
    "3d": timedelta(days=3),
    "1w": timedelta(weeks=1),
    "1M": timedelta(days=30),
}


def interval_to_timedelta(interval: str) -> timedelta:
    """Convert a Binance kline interval string (e.g. '1m', '4h') to timedelta."""
    if interval not in _INTERVAL_DELTAS:
        raise ValueError(
            f"Unsupported kline interval '{interval}'. "
            f"Supported: {sorted(_INTERVAL_DELTAS)}"
        )
    return _INTERVAL_DELTAS[interval]


def _get_client() -> BinanceAPI:
    """Return the shared BinanceAPI client, initialising it on first call."""
    global _client
    if _client is None:
        _client = BinanceAPI(
            os.getenv("BINANCE_API_KEY"),
            os.getenv("BINANCE_API_SECRET"),
            testnet=False,
        )
    return _client


def _to_utc_millis(value: datetime) -> int:
    """Convert a datetime (naive assumed UTC) to Unix epoch milliseconds."""
    dt_utc = (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )
    return int(dt_utc.timestamp() * 1000)


def _shape_usdm_klines_df(rows: list) -> pd.DataFrame:
    """Shape raw /fapi/v1/klines rows into extended price_parquet_v3 schema."""
    if not rows:
        empty_index = pd.DatetimeIndex([], tz="UTC", name="date")
        empty_df = pd.DataFrame(index=empty_index)
        for col in schema.usdm_kline_parquet_file_columns:
            empty_df[col] = pd.Series(dtype=schema.usdm_kline_parquet[col])
        return empty_df

    raw_df = pd.DataFrame(rows, columns=schema.binance_columns)
    raw_df["date"] = pd.to_datetime(raw_df["date"].astype("int64"), unit="ms", utc=True)
    raw_df["yymm"] = raw_df["date"].dt.strftime("%y%m").astype("string[pyarrow]")

    for col in schema.usdm_kline_parquet_file_columns:
        if col == "yymm":
            continue
        raw_df[col] = raw_df[col].astype(schema.usdm_kline_parquet[col])

    df = raw_df[["date"] + schema.usdm_kline_parquet_file_columns]
    df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date")
    return df.set_index("date")


def _paginate_ms_window(
    fetch_page: Callable[[int], Any],
    extract_ts: Callable[[Any], int],
    start_dt: datetime,
    end_dt: datetime,
    limit: int,
    max_limit: int,
    pause: float,
    endpoint_name: str,
) -> list:
    """Paginate a Binance time-bounded endpoint forward using last_ts + 1ms."""
    if not (1 <= limit <= max_limit):
        raise ValueError(f"limit must be between 1 and {max_limit}, got {limit}")

    start_ms = _to_utc_millis(start_dt)
    end_ms = _to_utc_millis(end_dt)
    if start_ms > end_ms:
        return []

    all_rows: list = []
    cursor = start_ms

    while cursor <= end_ms:
        batch = fetch_page(cursor)
        if not isinstance(batch, list):
            raise ValueError(f"Unexpected Binance {endpoint_name} response: {batch}")
        if not batch:
            break

        all_rows.extend(batch)
        last_ms = max(extract_ts(row) for row in batch)
        if last_ms < cursor:
            raise RuntimeError(
                f"Non-monotonic {endpoint_name} timestamp: {last_ms} < {cursor}"
            )
        if len(batch) < limit:
            break

        cursor = last_ms + 1
        if pause > 0:
            time.sleep(pause)

    return all_rows


def _parse_mark_price(val: Any) -> float:
    """Convert Binance markPrice field to float64, mapping empty/None to NaN."""
    if val is None or val == "":
        return float("nan")
    return float(val)


def _shape_funding_rate_df(rows: list) -> pd.DataFrame:
    """Shape raw /fapi/v1/fundingRate dicts into funding_rates_v3 schema."""
    if not rows:
        empty_index = pd.DatetimeIndex([], tz="UTC", name="date")
        empty_df = pd.DataFrame(index=empty_index)
        for col in schema.funding_rate_parquet_file_columns:
            empty_df[col] = pd.Series(dtype=schema.funding_rate_parquet[col])
        return empty_df

    records = [
        {
            "date": int(row["fundingTime"]),
            "funding_rate": float(row["fundingRate"]),
            "mark_price": _parse_mark_price(row.get("markPrice")),
        }
        for row in rows
    ]
    df = pd.DataFrame.from_records(records)
    df["date"] = pd.to_datetime(df["date"], unit="ms", utc=True)
    df["yymm"] = df["date"].dt.strftime("%y%m").astype("string[pyarrow]")
    df["funding_rate"] = df["funding_rate"].astype("float64")
    df["mark_price"] = df["mark_price"].astype("float64")

    df = df[["date"] + schema.funding_rate_parquet_file_columns]
    df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date")
    return df.set_index("date")


def download_usdm_klines(
    symbol: str,
    interval: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    client: Any = None,
    limit: int = 1000,
    pause: float = 0.0,
    logger: Any = None,
) -> pd.DataFrame:
    """Download Binance USD-M Futures klines in [start_dt, end_dt] (UTC)."""
    api = client if client is not None else _get_client()
    end_ms = _to_utc_millis(end_dt)

    all_rows = _paginate_ms_window(
        fetch_page=lambda cursor: api.futures_klines(
            symbol=symbol,
            interval=interval,
            startTime=cursor,
            endTime=end_ms,
            limit=limit,
        ),
        extract_ts=lambda row: int(row[0]),
        start_dt=start_dt,
        end_dt=end_dt,
        limit=limit,
        max_limit=1500,
        pause=pause,
        endpoint_name="futures_klines",
    )

    if logger is not None:
        logger.info(f"[USDM] Downloaded {len(all_rows)} klines for {symbol} ({interval})")

    return _shape_usdm_klines_df(all_rows)


def download_funding_rate(
    symbol: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    client: Any = None,
    limit: int = 1000,
    pause: float = 0.0,
    logger: Any = None,
) -> pd.DataFrame:
    """Download Binance USD-M Futures funding rate history in [start_dt, end_dt] (UTC)."""
    api = client if client is not None else _get_client()
    end_ms = _to_utc_millis(end_dt)

    all_rows = _paginate_ms_window(
        fetch_page=lambda cursor: api.futures_funding_rate(
            symbol=symbol,
            startTime=cursor,
            endTime=end_ms,
            limit=limit,
        ),
        extract_ts=lambda row: int(row["fundingTime"]),
        start_dt=start_dt,
        end_dt=end_dt,
        limit=limit,
        max_limit=1000,
        pause=pause,
        endpoint_name="futures_funding_rate",
    )

    if logger is not None:
        logger.info(f"[USDM] Downloaded {len(all_rows)} funding rates for {symbol}")

    return _shape_funding_rate_df(all_rows)
