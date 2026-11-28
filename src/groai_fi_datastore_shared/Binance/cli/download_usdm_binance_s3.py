"""
Download Binance USD-M Futures extended klines directly to S3 via DuckDB + PyArrow.

Usage (installed CLI):
    binance-download-usdm-s3 --symbol BTCUSDT --start-date 2020/01/01

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 --symbol BTCUSDT
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any, Optional, Sequence

import duckdb

from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
    download_usdm_klines,
    interval_to_timedelta,
)
from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    configure_duckdb_s3,
    get_max_date_s3,
    get_s3_glob,
    get_s3_prefix,
    write_parquet_to_s3,
)
from groai_fi_datastore_shared.Binance.utils import readable_error


def parse_arguments(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Binance USD-M Futures extended klines and upload to S3."
    )
    parser.add_argument("--symbol", type=str, required=True, help="Futures symbol (e.g. BTCUSDT)")
    parser.add_argument("--tframe", type=str, default="1m", help="Kline timeframe (default: 1m)")
    parser.add_argument(
        "--bucket",
        type=str,
        default=os.environ.get("S3_BUCKET_NAME", ""),
        help="S3 bucket name (default: $S3_BUCKET_NAME)",
    )
    parser.add_argument(
        "--price-root",
        type=str,
        default="usdm_prices_v3.parquet",
        help="Root prefix inside the bucket (default: usdm_prices_v3.parquet)",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default="2020/01/01",
        help="Fallback start date YYYY/MM/DD when no S3 data exists (default: 2020/01/01)",
    )
    parser.add_argument(
        "--exchange",
        type=str,
        default="BinanceUSDM",
        help="Exchange partition label (default: BinanceUSDM)",
    )
    return parser.parse_args(argv)


def _ensure_utc(value: datetime) -> datetime:
    return (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )


def run_for_symbol(
    symbol: str,
    tframe: str,
    bucket: str,
    price_root: str,
    start_date_fallback: datetime,
    exchange: str = "BinanceUSDM",
    *,
    client: Any = None,
    now: Optional[datetime] = None,
) -> int:
    """Download USD-M klines for one symbol and upload to S3 as Parquet v3."""
    step = interval_to_timedelta(tframe)
    con = configure_duckdb_s3(duckdb.connect())
    s3_prefix = get_s3_prefix(bucket, price_root, exchange, symbol)
    s3_glob = get_s3_glob(bucket, price_root, exchange, symbol)

    existing_max = get_max_date_s3(con, s3_glob)
    if existing_max is not None:
        start_dt = _ensure_utc(existing_max) + step
        print(f"  [{symbol}] Resuming from S3 MAX(date): {existing_max} -> start: {start_dt}")
    else:
        start_dt = _ensure_utc(start_date_fallback)
        print(f"  [{symbol}] No S3 data found; starting from {start_dt}")

    end_dt = _ensure_utc(now) if now is not None else datetime.now(tz=timezone.utc)
    if start_dt >= end_dt:
        print(f"  [{symbol}] Already up to date")
        return 0

    logger = logging.getLogger(f"binance.usdm.s3.{symbol}")
    logger.addHandler(logging.NullHandler())

    df = download_usdm_klines(
        symbol=symbol,
        interval=tframe,
        start_dt=start_dt,
        end_dt=end_dt,
        client=client,
        logger=logger,
    )
    if df.empty:
        print(f"  [{symbol}] No new data returned")
        return 0

    ts_ms = int(time.time() * 1000)
    s3_dest = f"{s3_prefix}/part.{ts_ms}.parquet"
    write_parquet_to_s3(df, s3_dest)
    print(f"  [{symbol}] Uploaded {len(df)} rows -> {s3_dest}")
    return len(df)


def run(argv: Optional[Sequence[str]] = None) -> None:
    """Main entry point (registered as `binance-download-usdm-s3` CLI)."""
    args = parse_arguments(argv)

    if not args.bucket:
        print("Error: S3 bucket not specified. Set --bucket or $S3_BUCKET_NAME.")
        sys.exit(1)

    try:
        start_date_fallback = datetime.strptime(args.start_date, "%Y/%m/%d")
    except ValueError:
        print(f"Error: Invalid --start-date format '{args.start_date}'. Use YYYY/MM/DD.")
        sys.exit(1)

    try:
        rows = run_for_symbol(
            symbol=args.symbol,
            tframe=args.tframe,
            bucket=args.bucket,
            price_root=args.price_root,
            start_date_fallback=start_date_fallback,
            exchange=args.exchange,
        )
        print(f"✓ {args.symbol}: {rows} USD-M kline rows uploaded to S3")
        sys.exit(0)
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"✗ {args.symbol}: {err}")
        sys.exit(1)


if __name__ == "__main__":
    run()
