"""
Shared utilities for Binance entry scripts
"""
from __future__ import annotations

import datetime as dt
import shutil
import time
from typing import Any, Callable


def copy_dir(source_dir, destination_dir, logger):
    """Copy directory from source to destination"""
    start_time = time.time()
    shutil.copytree(source_dir, destination_dir)
    logger.info(f'copy_dir takes {dt.timedelta(seconds=(time.time() - start_time))!s}')


def del_dir(destination_dir, logger):
    """Delete directory"""
    shutil.rmtree(destination_dir)
    logger.info(f'del_dir {destination_dir} executed')


_NON_SPOT_ROOTS = frozenset(
    {
        "usdm_perp_1m_v3.parquet",
        "usdm_perp_funding_v3.parquet",
        "usdm_prices_v3.parquet",
        "funding_rates_v3.parquet",
    }
)


def validate_spot_only_target(exchange: str, price_root: str, cli_name: str) -> None:
    """Reject USD-M Futures / funding-rate targets passed to Spot-only CLIs."""
    from pathlib import Path

    if str(exchange).strip().lower() == "binanceusdm":
        raise ValueError(
            f"{cli_name} is Spot-only and cannot be used with --exchange {exchange!r}. "
            "Use binance-download-usdm-perp-1m(-s3) or binance-download-usdm-perp-funding(-s3)."
        )

    parts_lower = {p.lower() for p in Path(str(price_root).rstrip("/\\")).parts}
    matched = sorted(parts_lower & _NON_SPOT_ROOTS)
    if matched:
        raise ValueError(
            f"{cli_name} is Spot-only and cannot target non-Spot dataset root {matched[0]!r}. "
            "Use binance-download-usdm-perp-1m(-s3) or binance-download-usdm-perp-funding(-s3)."
        )


def parse_skip_symbols(raw: str | None) -> set[str]:
    """Parse a comma-separated symbol list into normalized uppercase symbols."""
    if not raw:
        return set()
    return {tok.strip().upper() for tok in raw.split(",") if tok.strip()}


def get_active_spot_symbols(
    *,
    client: Any = None,
    max_retries: int = 5,
    retry_backoff: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> set[str]:
    """Return the set of Spot symbols currently in TRADING status on Binance."""
    import os

    from binance.client import Client as BinanceAPI

    from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
        _call_with_retry,
    )

    api = (
        client
        if client is not None
        else BinanceAPI(
            os.getenv("BINANCE_API_KEY"),
            os.getenv("BINANCE_API_SECRET"),
            testnet=False,
            ping=False,
        )
    )
    info = _call_with_retry(
        api.get_exchange_info,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        sleep_fn=sleep_fn,
        endpoint_name="get_exchange_info",
    )
    if not isinstance(info, dict) or not isinstance(info.get("symbols"), list):
        raise ValueError(f"Unexpected Binance get_exchange_info response: {info}")
    active = {
        row["symbol"]
        for row in info["symbols"]
        if isinstance(row, dict) and row.get("status") == "TRADING" and row.get("symbol")
    }
    if not active:
        raise RuntimeError("Binance get_exchange_info returned 0 TRADING symbols")
    return active
