"""
Download Binance USD-M Perpetual extended 1m klines directly to S3 via DuckDB + PyArrow.

Usage (installed CLI):
    binance-download-usdm-perp-1m-s3 --symbol BTCUSDT --start-date 2020/01/01

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 --symbol BTCUSDT
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from typing import Any

import duckdb

from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
    interval_to_timedelta,
    iter_usdm_klines,
    next_kline_start,
)
from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import ensure_utc
from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    configure_duckdb_s3,
    count_parts_s3,
    get_max_date_s3,
    get_s3_glob,
    get_s3_prefix,
    write_parquet_to_s3,
)
from groai_fi_datastore_shared.Binance.cli.shared import (
    validate_non_negative_finite,
    validate_usdm_kline_target,
)
from groai_fi_datastore_shared.Binance.utils import readable_error


def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Binance USD-M Futures extended klines and upload to S3."
    )
    parser.add_argument("--symbol", type=str, required=True, help="Futures symbol (e.g. BTCUSDT)")
    parser.add_argument(
        "--tframe",
        type=str,
        default="1m",
        help="Kline timeframe (default: 1m; CLI enforces 1m-only — resample downstream)",
    )
    parser.add_argument(
        "--bucket",
        type=str,
        default=os.environ.get("S3_BUCKET_NAME", ""),
        help="S3 bucket name (default: $S3_BUCKET_NAME)",
    )
    parser.add_argument(
        "--price-root",
        type=str,
        default="usdm_perp_1m_v3.parquet",
        help="Root prefix inside the bucket (default: usdm_perp_1m_v3.parquet)",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default="2020/01/01",
        help="Fallback start date YYYY/MM/DD when no S3 data exists (default: 2020/01/01)",
    )
    parser.add_argument(
        "--end-date",
        type=str,
        default=None,
        help="Optional end date YYYY/MM/DD (UTC midnight); defaults to current UTC time",
    )
    parser.add_argument(
        "--exchange",
        type=str,
        default="BinanceUSDM",
        help="Exchange partition label (default: BinanceUSDM)",
    )
    parser.add_argument(
        "--pause",
        type=float,
        default=0.15,
        help="Seconds to sleep between paginated API requests (default: 0.15)",
    )
    parser.add_argument(
        "--chunk-rows",
        type=int,
        default=100_000,
        help="Upload a Parquet part file every N rows during backfills (default: 100000)",
    )
    return parser.parse_args(argv)


def run_for_symbol(
    symbol: str,
    tframe: str,
    bucket: str,
    price_root: str,
    start_date_fallback: datetime,
    exchange: str = "BinanceUSDM",
    *,
    client: Any = None,
    now: datetime | None = None,
    pause: float = 0.0,
    chunk_rows: int = 100_000,
    limit: int = 1000,
    include_unclosed: bool = False,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> int:
    """Download USD-M klines for one symbol and upload to S3 as Parquet v3."""
    validate_usdm_kline_target(exchange, price_root, "binance-download-usdm-perp-1m-s3")
    if chunk_rows <= 0:
        raise ValueError(f"chunk_rows must be > 0, got {chunk_rows}")
    validate_non_negative_finite("pause", pause)
    if "_1m_" in price_root and tframe != "1m":
        raise ValueError(
            f"Root '{price_root}' is 1m-only (got tframe='{tframe}'). "
            "Store 1m klines and resample downstream for higher timeframes."
        )
    interval_to_timedelta(tframe)
    s3_prefix = get_s3_prefix(bucket, price_root, exchange, symbol)
    s3_glob = get_s3_glob(bucket, price_root, exchange, symbol)

    part_count = count_parts_s3(bucket, price_root, exchange, symbol)
    if part_count == 0:
        start_dt = ensure_utc(start_date_fallback)
        print(f"  [{symbol}] No S3 data found; starting from {start_dt}")
    else:
        con = configure_duckdb_s3(duckdb.connect())
        try:
            existing_max = get_max_date_s3(con, s3_glob, raise_on_error=True)
        finally:
            con.close()
        if existing_max is None:
            raise RuntimeError(
                f"S3 prefix {s3_prefix} has {part_count} part file(s) but MAX(date) returned None; "
                "refusing cold-start fallback to prevent duplicate data."
            )
        start_dt = next_kline_start(existing_max, tframe)
        print(f"  [{symbol}] Resuming from S3 MAX(date): {existing_max} -> start: {start_dt}")

    end_dt = ensure_utc(now) if now is not None else datetime.now(tz=timezone.utc)
    if start_dt >= end_dt:
        print(f"  [{symbol}] Already up to date")
        return 0

    logger = logging.getLogger(f"binance.usdm.s3.{symbol}")
    logger.addHandler(logging.NullHandler())

    total_rows = 0
    last_ts_ms = 0
    for chunk_df in iter_usdm_klines(
        symbol=symbol,
        interval=tframe,
        start_dt=start_dt,
        end_dt=end_dt,
        client=client,
        limit=limit,
        pause=pause,
        chunk_rows=chunk_rows,
        include_unclosed=include_unclosed,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        logger=logger,
        sleep_fn=sleep_fn,
    ):
        if chunk_df.empty:
            continue
        ts_ms = max(int(time.time() * 1000), last_ts_ms + 1)
        last_ts_ms = ts_ms
        s3_dest = f"{s3_prefix}/part.{ts_ms}.parquet"
        write_parquet_to_s3(chunk_df, s3_dest)
        total_rows += len(chunk_df)
        print(f"  [{symbol}] Uploaded {len(chunk_df)} rows -> {s3_dest}")

    if total_rows == 0:
        print(f"  [{symbol}] No new data returned")
    return total_rows


def run(argv: Sequence[str] | None = None) -> None:
    """Main entry point (registered as `binance-download-usdm-perp-1m-s3` CLI)."""
    args = parse_arguments(argv)

    if args.tframe != "1m":
        print(
            f"Error: binance-download-usdm-perp-1m-s3 enforces 1m-only storage (got --tframe '{args.tframe}'). "
            "Download 1m data and resample downstream for 15m/1h/4h/1d."
        )
        sys.exit(1)

    if args.chunk_rows <= 0:
        print(f"Error: --chunk-rows must be > 0, got {args.chunk_rows}.")
        sys.exit(1)
    try:
        validate_usdm_kline_target(args.exchange, args.price_root, "binance-download-usdm-perp-1m-s3")
        validate_non_negative_finite("--pause", args.pause)
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    if not args.bucket:
        print("Error: S3 bucket not specified. Set --bucket or $S3_BUCKET_NAME.")
        sys.exit(1)

    try:
        start_date_fallback = datetime.strptime(args.start_date, "%Y/%m/%d")
    except ValueError:
        print(f"Error: Invalid --start-date format '{args.start_date}'. Use YYYY/MM/DD.")
        sys.exit(1)

    end_date_dt: datetime | None = None
    if args.end_date is not None:
        try:
            end_date_dt = datetime.strptime(args.end_date, "%Y/%m/%d").replace(tzinfo=timezone.utc)
        except ValueError:
            print(f"Error: Invalid --end-date format '{args.end_date}'. Use YYYY/MM/DD.")
            sys.exit(1)
        if ensure_utc(start_date_fallback) >= end_date_dt:
            print(
                f"Error: --start-date ({args.start_date}) must be earlier than "
                f"--end-date ({args.end_date})."
            )
            sys.exit(1)

    try:
        rows = run_for_symbol(
            symbol=args.symbol,
            tframe=args.tframe,
            bucket=args.bucket,
            price_root=args.price_root,
            start_date_fallback=start_date_fallback,
            exchange=args.exchange,
            now=end_date_dt,
            pause=args.pause,
            chunk_rows=args.chunk_rows,
        )
        print(f"✓ {args.symbol}: {rows} USD-M kline rows uploaded to S3")
        sys.exit(0)
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"✗ {args.symbol}: {err}")
        sys.exit(1)


if __name__ == "__main__":
    run()
