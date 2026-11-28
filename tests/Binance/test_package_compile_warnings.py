"""Offline regression tests ensuring package sources compile with zero SyntaxWarnings."""
from __future__ import annotations

import warnings
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from groai_fi_datastore_shared.Binance.BacktestOrder import BacktestOrder
from groai_fi_datastore_shared.Binance.enums import AppEnv
from groai_fi_datastore_shared.Binance.utils import d


def test_all_package_sources_compile_without_syntax_warnings():
    src_root = Path(__file__).resolve().parents[2] / "src" / "groai_fi_datastore_shared"
    py_files = sorted(src_root.rglob("*.py"))
    assert py_files

    emitted: list[str] = []
    for path in py_files:
        source = path.read_text(encoding="utf-8")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", SyntaxWarning)
            compile(source, str(path), "exec")
        for item in caught:
            emitted.append(f"{path.name}:{item.lineno}: {item.message}")

    assert emitted == [], f"Unexpected SyntaxWarning(s): {emitted}"


def _build_backtest_order(user_id: str | None, bot_id: str | None) -> BacktestOrder:
    data_store = MagicMock()
    data_store.target_asset = "BTC"

    exch_order = MagicMock()
    exch_order.get_spec.return_value = {"min_qty": d(1), "min_notional": d(10)}
    exch_order.get_margin_info.return_value = {"marginRatio": d(5)}

    trade_args = {
        "symbol": "BTCUSDT",
        "target_asset": "BTC",
        "spot_margin": "spot",
        "leverage_ratio": "1",
        "margin_call_level": "1.1",
        "max_margin_qty": "10",
        "user_id": user_id,
        "bot_id": bot_id,
    }
    return BacktestOrder(data_store, exch_order, trade_args, AppEnv.BACKTEST, MagicMock())


def test_backtest_order_enforces_non_null_user_id_and_bot_id():
    with pytest.raises(AssertionError, match=r"BacktestOrder\.user_id cannot be None"):
        _build_backtest_order(user_id=None, bot_id="b1")

    with pytest.raises(AssertionError, match=r"BacktestOrder\.bot_id cannot be None"):
        _build_backtest_order(user_id="u1", bot_id=None)

    order = _build_backtest_order(user_id="u1", bot_id="b1")
    assert order.user_bot_id == "u1.b1"
