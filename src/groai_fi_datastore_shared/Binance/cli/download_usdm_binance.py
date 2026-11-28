"""
Download Binance USD-M Futures extended klines to local Parquet v3 storage.

Usage (installed CLI):
    binance-download-usdm --symbol BTCUSDT --tframe 1m --path /data/usdm_prices_v3.parquet

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.download_usdm_binance --symbol BTCUSDT --path /data/usdm_prices_v3.parquet
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Sequence

from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
    download_usdm_klines,
    interval_to_timedelta,
)
from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
    get_max_date_local,
    next_part_path,
    write_parquet_v3_local,
)
from groai_fi_datastore_shared.Binance.helper import FileLock
from groai_fi_datastore_shared.Binance.utils import readable_error


def parse_arguments(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Binance USD-M Futures extended klines to local Parquet v3."
    )
    parser.add_argument("--symbol", type=str, required=True, help="Futures symbol (e.g. BTCUSDT)")
    parser.add_argument("--tframe", type=str, default="1m", help="Kline timeframe (default: 1m)")
    parser.add_argument(
        "--path",
        type=str,
        required=True,
        help="Root directory for local Parquet v3 dataset (e.g. /data/usdm_prices_v3.parquet)",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default="2020/01/01",
        help="Fallback start date YYYY/MM/DD when no local data exists (default: 2020/01/01)",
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
    root_path: str,
    start_date_fallback: datetime,
    exchange: str = "BinanceUSDM",
    *,
    client: Any = None,
    now: Optional[datetime] = None,
) -> int:
    """Incrementally download USD-M klines for one symbol to local Parquet v3."""
    step = interval_to_timedelta(tframe)
    symbol_dir = Path(root_path).expanduser() / f"exchange={exchange}" / f"symbol={symbol}"
    symbol_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(f"binance.usdm.local.{symbol}")
    logger.addHandler(logging.NullHandler())

    lock_file = symbol_dir / ".write.lock"
    with FileLock(lock_file, logger, safety_buffer=0):
        existing_max = get_max_date_local(symbol_dir)
        if existing_max is not None:
            start_dt = existing_max + step
            print(f"  [{symbol}] Resuming from local MAX(date): {existing_max} -> start: {start_dt}")
        else:
            start_dt = _ensure_utc(start_date_fallback)
            print(f"  [{symbol}] No local data found; starting from {start_dt}")

        end_dt = _ensure_utc(now) if now is not None else datetime.now(tz=timezone.utc)
        if start_dt >= end_dt:
            print(f"  [{symbol}] Already up to date")
            return 0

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

        dest_path = next_part_path(symbol_dir)
        write_parquet_v3_local(df, dest_path)
        print(f"  [{symbol}] Wrote {len(df)} rows -> {dest_path}")
        return len(df)


def run(argv: Optional[Sequence[str]] = None) -> None:
    """Main entry point (registered as `binance-download-usdm` CLI)."""
    args = parse_arguments(argv)

    try:
        start_date_fallback = datetime.strptime(args.start_date, "%Y/%m/%d")
    except ValueError:
        print(f"Error: Invalid --start-date format '{args.start_date}'. Use YYYY/MM/DD.")
        sys.exit(1)

    try:
        rows = run_for_symbol(
            symbol=args.symbol,
            tframe=args.tframe,
            root_path=args.path,
            start_date_fallback=start_date_fallback,
            exchange=args.exchange,
        )
        print(f"✓ {args.symbol}: {rows} USD-M kline rows written")
        sys.exit(0)
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"✗ {args.symbol}: {err}")
        sys.exit(1)


if __name__ == "__main__":
    run()
