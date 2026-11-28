"""
Download Binance USD-M Perpetual extended 1m klines to local Parquet v3 storage.

Usage (installed CLI):
    binance-download-usdm-perp-1m --symbol BTCUSDT --path /data/usdm_perp_1m_v3.parquet

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.download_usdm_binance --symbol BTCUSDT --path /data/usdm_perp_1m_v3.parquet
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
    interval_to_timedelta,
    iter_usdm_klines,
    next_kline_start,
)
from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
    ensure_utc,
    get_max_date_local,
    next_part_path,
    write_parquet_v3_local,
)
from groai_fi_datastore_shared.Binance.cli.shared import (
    validate_non_negative_finite,
    validate_usdm_kline_target,
)
from groai_fi_datastore_shared.Binance.helper import FileLock
from groai_fi_datastore_shared.Binance.utils import readable_error


def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Binance USD-M Futures extended klines to local Parquet v3."
    )
    parser.add_argument("--symbol", type=str, required=True, help="Futures symbol (e.g. BTCUSDT)")
    parser.add_argument(
        "--tframe",
        type=str,
        default="1m",
        help="Kline timeframe (default: 1m; CLI enforces 1m-only — resample downstream)",
    )
    parser.add_argument(
        "--path",
        type=str,
        required=True,
        help="Root directory for local Parquet v3 dataset (e.g. /data/usdm_perp_1m_v3.parquet)",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default="2020/01/01",
        help="Fallback start date YYYY/MM/DD when no local data exists (default: 2020/01/01)",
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
        help="Flush a Parquet part file every N rows during backfills (default: 100000)",
    )
    return parser.parse_args(argv)


def run_for_symbol(
    symbol: str,
    tframe: str,
    root_path: str,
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
    """Incrementally download USD-M klines for one symbol to local Parquet v3."""
    validate_usdm_kline_target(exchange, root_path, "binance-download-usdm-perp-1m")
    if chunk_rows <= 0:
        raise ValueError(f"chunk_rows must be > 0, got {chunk_rows}")
    validate_non_negative_finite("pause", pause)
    if "_1m_" in Path(root_path).name and tframe != "1m":
        raise ValueError(
            f"Root '{Path(root_path).name}' is 1m-only (got tframe='{tframe}'). "
            "Store 1m klines and resample downstream for higher timeframes."
        )
    interval_to_timedelta(tframe)
    symbol_dir = Path(root_path).expanduser() / f"exchange={exchange}" / f"symbol={symbol}"
    symbol_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(f"binance.usdm.local.{symbol}")
    logger.addHandler(logging.NullHandler())

    lock_file = symbol_dir / ".write.lock"
    with FileLock(lock_file, logger, safety_buffer=0) as lock:
        existing_max = get_max_date_local(symbol_dir)
        if existing_max is not None:
            start_dt = next_kline_start(existing_max, tframe)
            print(f"  [{symbol}] Resuming from local MAX(date): {existing_max} -> start: {start_dt}")
        else:
            start_dt = ensure_utc(start_date_fallback)
            print(f"  [{symbol}] No local data found; starting from {start_dt}")

        end_dt = ensure_utc(now) if now is not None else datetime.now(tz=timezone.utc)
        if start_dt >= end_dt:
            print(f"  [{symbol}] Already up to date")
            return 0

        total_rows = 0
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
            dest_path = next_part_path(symbol_dir)
            write_parquet_v3_local(chunk_df, dest_path)
            lock.refresh()
            total_rows += len(chunk_df)
            print(f"  [{symbol}] Wrote {len(chunk_df)} rows -> {dest_path}")

        if total_rows == 0:
            print(f"  [{symbol}] No new data returned")
        return total_rows


def run(argv: Sequence[str] | None = None) -> None:
    """Main entry point (registered as `binance-download-usdm-perp-1m` CLI)."""
    args = parse_arguments(argv)

    if args.tframe != "1m":
        print(
            f"Error: binance-download-usdm-perp-1m enforces 1m-only storage (got --tframe '{args.tframe}'). "
            "Download 1m data and resample downstream for 15m/1h/4h/1d."
        )
        sys.exit(1)

    if args.chunk_rows <= 0:
        print(f"Error: --chunk-rows must be > 0, got {args.chunk_rows}.")
        sys.exit(1)
    try:
        validate_usdm_kline_target(args.exchange, args.path, "binance-download-usdm-perp-1m")
        validate_non_negative_finite("--pause", args.pause)
    except ValueError as e:
        print(f"Error: {e}")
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
            root_path=args.path,
            start_date_fallback=start_date_fallback,
            exchange=args.exchange,
            now=end_date_dt,
            pause=args.pause,
            chunk_rows=args.chunk_rows,
        )
        print(f"✓ {args.symbol}: {rows} USD-M kline rows written")
        sys.exit(0)
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"✗ {args.symbol}: {err}")
        sys.exit(1)


if __name__ == "__main__":
    run()
