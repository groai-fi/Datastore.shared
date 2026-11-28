"""Pure-API downloaders for Binance USD-M Futures klines and funding rates."""
from __future__ import annotations

import math
import os
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from typing import Any

import pandas as pd
from binance.client import Client as BinanceAPI
from binance.exceptions import BinanceAPIException, BinanceRequestException
from dateutil.relativedelta import relativedelta
from requests.exceptions import RequestException

from . import schema
from .cli.parquet_v3_utils import ensure_utc

_client: BinanceAPI | None = None
_MAX_RETRY_AFTER_SECONDS = 120.0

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


def next_kline_start(last_open_dt: datetime, interval: str) -> datetime:
    """Compute the next candle open timestamp in UTC, handling calendar months for '1M'."""
    step = interval_to_timedelta(interval)
    dt_utc = ensure_utc(last_open_dt)
    if interval == "1M":
        return dt_utc + relativedelta(months=1)
    return dt_utc + step


def _get_client() -> BinanceAPI:
    """Return the shared BinanceAPI client, initialising it on first call."""
    global _client
    if _client is None:
        _client = BinanceAPI(
            os.getenv("BINANCE_API_KEY"),
            os.getenv("BINANCE_API_SECRET"),
            testnet=False,
            ping=False,
        )
    return _client


def _validate_non_negative_finite(name: str, value: float) -> None:
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite number >= 0, got {value}")


def get_active_usdm_symbols(
    *,
    client: Any = None,
    contract_type: str | None = "PERPETUAL",
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    logger: Any = None,
) -> set[str]:
    """Return the set of USD-M Futures symbols currently in TRADING status.

    By default filters to ``contract_type="PERPETUAL"`` to exclude quarterly
    delivery contracts; pass ``contract_type=None`` to include all contract types.
    """
    if max_retries < 0:
        raise ValueError(f"max_retries must be >= 0, got {max_retries}")
    _validate_non_negative_finite("retry_backoff", retry_backoff)
    api = client if client is not None else _get_client()
    info = _call_with_retry(
        api.futures_exchange_info,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        sleep_fn=sleep_fn,
        logger=logger,
        endpoint_name="futures_exchange_info",
    )
    if not isinstance(info, dict) or not isinstance(info.get("symbols"), list):
        raise ValueError(f"Unexpected Binance futures_exchange_info response: {info}")
    active = {
        row["symbol"]
        for row in info["symbols"]
        if isinstance(row, dict)
        and row.get("status") == "TRADING"
        and (contract_type is None or row.get("contractType") == contract_type)
        and row.get("symbol")
    }
    if not active:
        detail = f" matching contractType={contract_type!r}" if contract_type is not None else ""
        raise RuntimeError(
            f"Binance futures_exchange_info returned 0 TRADING symbols{detail}"
        )
    return active


def _to_utc_millis(value: datetime) -> int:
    """Convert a datetime (naive assumed UTC) to Unix epoch milliseconds."""
    return int(ensure_utc(value).timestamp() * 1000)


def _is_retryable_error(exc: Exception) -> tuple[bool, float | None]:
    """Return (is_retryable, retry_after_seconds) for Binance/network exceptions."""
    if isinstance(exc, BinanceAPIException):
        status = getattr(exc, "status_code", None)
        if status == 429 or (status is not None and status >= 500):
            retry_after: float | None = None
            resp = getattr(exc, "response", None)
            headers = getattr(resp, "headers", None)
            if headers is not None:
                raw_ra = headers.get("Retry-After")
                if raw_ra is None:
                    raw_ra = headers.get("retry-after")
                if raw_ra is not None:
                    try:
                        parsed = float(raw_ra)
                    except (TypeError, ValueError):
                        retry_after = None
                    else:
                        if math.isnan(parsed):
                            retry_after = None
                        elif math.isinf(parsed):
                            retry_after = float("inf") if parsed > 0 else 0.0
                        else:
                            retry_after = max(0.0, parsed)
            return True, retry_after
        return False, None

    if isinstance(exc, (BinanceRequestException, RequestException, TimeoutError, ConnectionError)):
        return True, None

    return False, None


def _validate_pagination_params(
    *,
    limit: int,
    max_limit: int,
    pause: float,
    chunk_rows: int | None,
    require_chunk_rows: bool,
    max_retries: int,
    retry_backoff: float,
) -> None:
    if not (1 <= limit <= max_limit):
        raise ValueError(f"limit must be between 1 and {max_limit}, got {limit}")
    _validate_non_negative_finite("pause", pause)
    if require_chunk_rows:
        if chunk_rows is None or chunk_rows <= 0:
            raise ValueError(f"chunk_rows must be > 0, got {chunk_rows}")
    elif chunk_rows is not None and chunk_rows <= 0:
        raise ValueError(f"chunk_rows must be > 0, got {chunk_rows}")
    if max_retries < 0:
        raise ValueError(f"max_retries must be >= 0, got {max_retries}")
    _validate_non_negative_finite("retry_backoff", retry_backoff)


def _call_with_retry(
    fn: Callable[[], Any],
    *,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    max_retry_after: float = _MAX_RETRY_AFTER_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    logger: Any = None,
    endpoint_name: str = "",
) -> Any:
    """Execute a Binance API call with exponential backoff on rate limits and 5xx/network errors."""
    if max_retries < 0:
        raise ValueError(f"max_retries must be >= 0, got {max_retries}")
    _validate_non_negative_finite("retry_backoff", retry_backoff)
    _validate_non_negative_finite("max_retry_after", max_retry_after)

    for attempt in range(max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            retryable, retry_after = _is_retryable_error(exc)
            if (
                not retryable
                or attempt >= max_retries
                or (retry_after is not None and retry_after > max_retry_after)
            ):
                raise
            delay = min(retry_backoff * (2**attempt), 60.0)
            if retry_after is not None:
                delay = max(delay, retry_after)
            if logger is not None:
                logger.warning(
                    f"[USDM] {endpoint_name} transient error ({exc}); retrying in {delay:.2f}s "
                    f"(attempt {attempt + 1}/{max_retries})"
                )
            sleep_fn(delay)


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

    df = raw_df[["date", *schema.usdm_kline_parquet_file_columns]]
    df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date")
    return df.set_index("date")


def _paginate_ms_chunks(
    fetch_page: Callable[[int], Any],
    extract_ts: Callable[[Any], int],
    start_dt: datetime,
    end_dt: datetime,
    *,
    limit: int,
    max_limit: int,
    pause: float,
    endpoint_name: str,
    chunk_rows: int | None = None,
    row_filter: Callable[[Any], bool] | None = None,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    logger: Any = None,
) -> Iterator[list]:
    """Paginate a Binance time-bounded endpoint forward, yielding bounded row chunks."""
    _validate_pagination_params(
        limit=limit,
        max_limit=max_limit,
        pause=pause,
        chunk_rows=chunk_rows,
        require_chunk_rows=False,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
    )

    start_ms = _to_utc_millis(start_dt)
    end_ms = _to_utc_millis(end_dt)
    if start_ms > end_ms:
        return

    buffer: list = []
    last_emitted_ms: int | None = None
    cursor = start_ms

    while cursor <= end_ms:
        batch = _call_with_retry(
            lambda c=cursor: fetch_page(c),
            max_retries=max_retries,
            retry_backoff=retry_backoff,
            sleep_fn=sleep_fn,
            logger=logger,
            endpoint_name=endpoint_name,
        )
        if not isinstance(batch, list):
            raise ValueError(f"Unexpected Binance {endpoint_name} response: {batch}")
        if not batch:
            break

        last_ms = max(extract_ts(row) for row in batch)
        if last_ms < cursor:
            raise RuntimeError(
                f"Non-monotonic {endpoint_name} timestamp: {last_ms} < {cursor}"
            )

        kept = [row for row in batch if row_filter is None or row_filter(row)]
        if chunk_rows is not None and chunk_rows > 0 and last_emitted_ms is not None:
            kept = [row for row in kept if extract_ts(row) > last_emitted_ms]

        buffer.extend(kept)
        if chunk_rows is not None and chunk_rows > 0 and len(buffer) >= chunk_rows:
            last_emitted_ms = max(extract_ts(row) for row in buffer)
            yield buffer
            buffer = []

        if len(batch) < limit:
            break

        cursor = last_ms + 1
        if pause > 0:
            sleep_fn(pause)

    if buffer:
        yield buffer


def _parse_mark_price(val: Any) -> float:
    """Convert Binance markPrice field to float64, mapping empty/None to NaN."""
    if val is None or val == "":
        return float("nan")
    return float(val)


def _shape_funding_rate_df(rows: list) -> pd.DataFrame:
    """Shape raw /fapi/v1/fundingRate dicts into usdm_perp_funding_v3 schema."""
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

    df = df[["date", *schema.funding_rate_parquet_file_columns]]
    df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date")
    return df.set_index("date")


def iter_usdm_klines(
    symbol: str,
    interval: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    client: Any = None,
    limit: int = 1000,
    pause: float = 0.0,
    chunk_rows: int = 100_000,
    include_unclosed: bool = False,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    logger: Any = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Iterator[pd.DataFrame]:
    """Stream Binance USD-M Futures klines in bounded DataFrame chunks (UTC)."""
    interval_to_timedelta(interval)
    _validate_pagination_params(
        limit=limit,
        max_limit=1500,
        pause=pause,
        chunk_rows=chunk_rows,
        require_chunk_rows=True,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
    )
    api = client if client is not None else _get_client()
    end_ms = _to_utc_millis(end_dt)
    row_filter = None if include_unclosed else (lambda row: int(row[6]) < end_ms)

    chunks = _paginate_ms_chunks(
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
        chunk_rows=chunk_rows,
        row_filter=row_filter,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        sleep_fn=sleep_fn,
        logger=logger,
    )
    return (_shape_usdm_klines_df(chunk) for chunk in chunks)


def download_usdm_klines(
    symbol: str,
    interval: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    client: Any = None,
    limit: int = 1000,
    pause: float = 0.0,
    include_unclosed: bool = False,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    logger: Any = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> pd.DataFrame:
    """Download Binance USD-M Futures klines in [start_dt, end_dt] (UTC)."""
    interval_to_timedelta(interval)
    _validate_pagination_params(
        limit=limit,
        max_limit=1500,
        pause=pause,
        chunk_rows=None,
        require_chunk_rows=False,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
    )
    api = client if client is not None else _get_client()
    end_ms = _to_utc_millis(end_dt)
    row_filter = None if include_unclosed else (lambda row: int(row[6]) < end_ms)

    all_rows: list = []
    for chunk in _paginate_ms_chunks(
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
        chunk_rows=None,
        row_filter=row_filter,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        sleep_fn=sleep_fn,
        logger=logger,
    ):
        all_rows.extend(chunk)

    if logger is not None:
        logger.info(f"[USDM] Downloaded {len(all_rows)} klines for {symbol} ({interval})")

    return _shape_usdm_klines_df(all_rows)


def iter_funding_rate(
    symbol: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    client: Any = None,
    limit: int = 1000,
    pause: float = 0.0,
    chunk_rows: int = 100_000,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    logger: Any = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Iterator[pd.DataFrame]:
    """Stream Binance USD-M Futures funding rates in bounded DataFrame chunks (UTC)."""
    _validate_pagination_params(
        limit=limit,
        max_limit=1000,
        pause=pause,
        chunk_rows=chunk_rows,
        require_chunk_rows=True,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
    )
    api = client if client is not None else _get_client()
    end_ms = _to_utc_millis(end_dt)

    chunks = _paginate_ms_chunks(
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
        chunk_rows=chunk_rows,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        sleep_fn=sleep_fn,
        logger=logger,
    )
    return (_shape_funding_rate_df(chunk) for chunk in chunks)


def download_funding_rate(
    symbol: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    client: Any = None,
    limit: int = 1000,
    pause: float = 0.0,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    logger: Any = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> pd.DataFrame:
    """Download Binance USD-M Futures funding rate history in [start_dt, end_dt] (UTC)."""
    _validate_pagination_params(
        limit=limit,
        max_limit=1000,
        pause=pause,
        chunk_rows=None,
        require_chunk_rows=False,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
    )
    api = client if client is not None else _get_client()
    end_ms = _to_utc_millis(end_dt)

    all_rows: list = []
    for chunk in _paginate_ms_chunks(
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
        chunk_rows=None,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        sleep_fn=sleep_fn,
        logger=logger,
    ):
        all_rows.extend(chunk)

    if logger is not None:
        logger.info(f"[USDM] Downloaded {len(all_rows)} funding rates for {symbol}")

    return _shape_funding_rate_df(all_rows)
