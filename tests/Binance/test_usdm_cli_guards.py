"""Offline unit tests for USD-M / funding CLI target isolation, finite --pause, and skip-symbols."""

from __future__ import annotations

import inspect
import math
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest


class TestUsdmSharedTargetValidators:
    """Verify shared USD-M kline/funding target validators and finite helper."""

    def test_validate_usdm_kline_target_rejects_spot_and_funding_roots(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.shared import validate_usdm_kline_target

        for bad_exchange in ("Binance", "binance", " BINANCE "):
            with pytest.raises(ValueError, match="USD-M"):
                validate_usdm_kline_target(bad_exchange, "usdm_perp_1m_v3.parquet", "test-cli")

        for bad_root in (
            "prices_v3.parquet",
            "usdm_perp_funding_v3.parquet",
            "funding_rates_v3.parquet",
            "/data/prices_v3.parquet/",
            "./usdm_perp_funding_v3.parquet",
            "a/b/../prices_v3.parquet",
            "dir\\Funding_Rates_V3.parquet\\",
            "USDM_PERP_FUNDING_V3.PARQUET/",
        ):
            with pytest.raises(ValueError):
                validate_usdm_kline_target("BinanceUSDM", bad_root, "test-cli")

        for ok_root in (
            "usdm_perp_1m_v3.parquet",
            "usdm_prices_v3.parquet",
            "usdm_perp_1m_v3.parquet/",
            str(tmp_path),
        ):
            validate_usdm_kline_target("BinanceUSDM", ok_root, "test-cli")

    def test_validate_usdm_funding_target_rejects_spot_and_kline_roots(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.shared import validate_usdm_funding_target

        for bad_exchange in ("Binance", "binance", " BINANCE "):
            with pytest.raises(ValueError, match="USD-M"):
                validate_usdm_funding_target(bad_exchange, "usdm_perp_funding_v3.parquet", "test-cli")

        for bad_root in (
            "prices_v3.parquet",
            "usdm_perp_1m_v3.parquet",
            "usdm_prices_v3.parquet",
            "/data/prices_v3.parquet/",
            "./usdm_perp_1m_v3.parquet",
            "a/b/../usdm_prices_v3.parquet",
            "dir\\USDM_Perp_1m_V3.parquet\\",
            "PRICES_V3.PARQUET",
        ):
            with pytest.raises(ValueError):
                validate_usdm_funding_target("BinanceUSDM", bad_root, "test-cli")

        for ok_root in (
            "usdm_perp_funding_v3.parquet",
            "funding_rates_v3.parquet",
            "usdm_perp_funding_v3.parquet/",
            str(tmp_path),
        ):
            validate_usdm_funding_target("BinanceUSDM", ok_root, "test-cli")

    def test_normalize_target_root_cross_platform_equivalence(self):
        from groai_fi_datastore_shared.Binance.cli.shared import normalize_target_root

        equivalent = (
            "shared.parquet",
            "shared.parquet/",
            "./shared.parquet",
            "shared.parquet\\",
            "a/../shared.parquet",
            "Shared.Parquet",
        )
        assert len({normalize_target_root(p) for p in equivalent}) == 1
        assert normalize_target_root("a/b/../shared.parquet") == normalize_target_root("a/shared.parquet\\")
        assert normalize_target_root("a/shared.parquet") != normalize_target_root("b/shared.parquet")

    def test_validate_non_negative_finite(self):
        from groai_fi_datastore_shared.Binance.cli.shared import validate_non_negative_finite

        for ok_val in (0, 0.0, -0.0, 0.15):
            validate_non_negative_finite("pause", ok_val)

        for bad_val in (float("nan"), float("inf"), float("-inf"), -0.1):
            with pytest.raises(ValueError, match="pause"):
                validate_non_negative_finite("pause", bad_val)

    def test_validate_spot_only_target_signature_and_semantics_preserved(self):
        from groai_fi_datastore_shared.Binance.cli.shared import validate_spot_only_target

        params = list(inspect.signature(validate_spot_only_target).parameters.keys())
        assert params == ["exchange", "price_root", "cli_name"]

        validate_spot_only_target("Binance", "prices_v3.parquet", "spot-cli")
        with pytest.raises(ValueError, match="Spot-only"):
            validate_spot_only_target("BinanceUSDM", "prices_v3.parquet", "spot-cli")
        with pytest.raises(ValueError, match="Spot-only"):
            validate_spot_only_target("Binance", "usdm_perp_1m_v3.parquet", "spot-cli")


class TestStandaloneUsdmAndFundingCliGuards:
    """Verify all 4 standalone USD-M/funding CLIs reject wrong targets before side effects."""

    @pytest.mark.parametrize(
        ("exchange", "subdir"),
        [
            ("Binance", "ok_root"),
            (" binance ", "ok_root"),
            ("BinanceUSDM", "prices_v3.parquet"),
            ("BinanceUSDM", "usdm_perp_funding_v3.parquet"),
            ("BinanceUSDM", "funding_rates_v3.parquet"),
            ("BinanceUSDM", "nested/Prices_V3.parquet"),
        ],
    )
    def test_local_usdm_run_for_symbol_rejects_bad_target_before_mkdir_or_client(
        self, tmp_path, exchange, subdir
    ):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol,
        )

        root = tmp_path / subdir
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance.iter_usdm_klines"
            ) as mock_iter,
            pytest.raises(ValueError),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                root_path=str(root),
                start_date_fallback=datetime(2024, 1, 1, tzinfo=timezone.utc),
                exchange=exchange,
            )
        mock_iter.assert_not_called()
        assert not (root / f"exchange={exchange}" / "symbol=BTCUSDT").exists()
        assert not root.exists()

    @pytest.mark.parametrize(
        ("exchange", "subdir"),
        [
            ("Binance", "ok_root"),
            (" binance ", "ok_root"),
            ("BinanceUSDM", "prices_v3.parquet"),
            ("BinanceUSDM", "usdm_perp_1m_v3.parquet"),
            ("BinanceUSDM", "usdm_prices_v3.parquet"),
            ("BinanceUSDM", "nested/USDM_Perp_1m_V3.parquet"),
        ],
    )
    def test_local_funding_run_for_symbol_rejects_bad_target_before_mkdir_or_client(
        self, tmp_path, exchange, subdir
    ):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run_for_symbol,
        )

        root = tmp_path / subdir
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.iter_funding_rate"
            ) as mock_iter,
            pytest.raises(ValueError),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                root_path=str(root),
                start_date_fallback=datetime(2024, 1, 1, tzinfo=timezone.utc),
                exchange=exchange,
            )
        mock_iter.assert_not_called()
        assert not (root / f"exchange={exchange}" / "symbol=BTCUSDT").exists()
        assert not root.exists()

    @pytest.mark.parametrize(
        ("exchange", "bad_root"),
        [
            ("Binance", "usdm_perp_1m_v3.parquet"),
            (" binance ", "usdm_perp_1m_v3.parquet"),
            ("BinanceUSDM", "prices_v3.parquet"),
            ("BinanceUSDM", "/data/prices_v3.parquet/"),
            ("BinanceUSDM", "./usdm_perp_funding_v3.parquet"),
            ("BinanceUSDM", "dir\\Funding_Rates_V3.parquet\\"),
            ("BinanceUSDM", "a/b/../USDM_Perp_Funding_V3.parquet"),
        ],
    )
    def test_s3_usdm_run_for_symbol_rejects_bad_target_before_s3_duckdb_or_client(
        self, exchange, bad_root
    ):
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol,
        )

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3") as m_parts,
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.duckdb.connect") as m_ddb,
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.configure_duckdb_s3") as m_cfg,
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.get_max_date_s3") as m_max,
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.write_parquet_to_s3") as m_write,
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.iter_usdm_klines") as m_iter,
            pytest.raises(ValueError),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root=bad_root,
                start_date_fallback=datetime(2024, 1, 1, tzinfo=timezone.utc),
                exchange=exchange,
            )
        for mock_fn in (m_parts, m_ddb, m_cfg, m_max, m_write, m_iter):
            mock_fn.assert_not_called()

    @pytest.mark.parametrize(
        ("exchange", "bad_root"),
        [
            ("Binance", "usdm_perp_funding_v3.parquet"),
            (" binance ", "usdm_perp_funding_v3.parquet"),
            ("BinanceUSDM", "prices_v3.parquet"),
            ("BinanceUSDM", "/data/prices_v3.parquet/"),
            ("BinanceUSDM", "./usdm_perp_1m_v3.parquet"),
            ("BinanceUSDM", "dir\\USDM_Prices_V3.parquet\\"),
            ("BinanceUSDM", "a/b/../USDM_Perp_1m_V3.parquet"),
        ],
    )
    def test_s3_funding_run_for_symbol_rejects_bad_target_before_s3_duckdb_or_client(
        self, exchange, bad_root
    ):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol,
        )

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3") as m_parts,
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.duckdb.connect") as m_ddb,
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.configure_duckdb_s3") as m_cfg,
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.get_max_date_s3") as m_max,
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.write_parquet_to_s3") as m_write,
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.iter_funding_rate") as m_iter,
            pytest.raises(ValueError),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                bucket="bkt",
                funding_root=bad_root,
                start_date_fallback=datetime(2024, 1, 1, tzinfo=timezone.utc),
                exchange=exchange,
            )
        for mock_fn in (m_parts, m_ddb, m_cfg, m_max, m_write, m_iter):
            mock_fn.assert_not_called()

    def test_standalone_run_exits_1_before_run_for_symbol_even_without_bucket(
        self, tmp_path, monkeypatch, capsys
    ):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run as run_funding_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run as run_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run as run_usdm_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run as run_usdm_s3,
        )

        monkeypatch.delenv("S3_BUCKET_NAME", raising=False)

        local_cases = (
            (
                run_usdm_local,
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance.run_for_symbol",
                [
                    ["--symbol", "BTCUSDT", "--path", str(tmp_path), "--exchange", "Binance"],
                    ["--symbol", "BTCUSDT", "--path", str(tmp_path / "prices_v3.parquet")],
                    ["--symbol", "BTCUSDT", "--path", str(tmp_path / "usdm_perp_funding_v3.parquet")],
                ],
            ),
            (
                run_funding_local,
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.run_for_symbol",
                [
                    ["--symbol", "BTCUSDT", "--path", str(tmp_path), "--exchange", "Binance"],
                    ["--symbol", "BTCUSDT", "--path", str(tmp_path / "prices_v3.parquet")],
                    ["--symbol", "BTCUSDT", "--path", str(tmp_path / "usdm_perp_1m_v3.parquet")],
                ],
            ),
        )
        for cli_run, target, arg_lists in local_cases:
            for argv in arg_lists:
                with patch(target) as mock_fn:
                    with pytest.raises(SystemExit) as exc:
                        cli_run(argv)
                    assert exc.value.code == 1
                    mock_fn.assert_not_called()

        s3_cases = (
            (
                run_usdm_s3,
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.run_for_symbol",
                [
                    ["--symbol", "BTCUSDT", "--exchange", "Binance"],
                    ["--symbol", "BTCUSDT", "--price-root", "prices_v3.parquet"],
                    ["--symbol", "BTCUSDT", "--price-root", "./usdm_perp_funding_v3.parquet/"],
                ],
            ),
            (
                run_funding_s3,
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.run_for_symbol",
                [
                    ["--symbol", "BTCUSDT", "--exchange", "Binance"],
                    ["--symbol", "BTCUSDT", "--funding-root", "prices_v3.parquet"],
                    ["--symbol", "BTCUSDT", "--funding-root", "dir\\USDM_Perp_1m_V3.parquet\\"],
                ],
            ),
        )
        for cli_run, target, arg_lists in s3_cases:
            for argv in arg_lists:
                capsys.readouterr()
                with patch(target) as mock_fn:
                    with pytest.raises(SystemExit) as exc:
                        cli_run(argv)
                    assert exc.value.code == 1
                    mock_fn.assert_not_called()
                out = capsys.readouterr().out
                assert "S3 bucket not specified" not in out


class TestFiniteNonNegativePauseGuards:
    """Verify nan/inf/-inf/-0.1 rejection and -0.0 acceptance across all 5 USD-M/funding CLIs."""

    @pytest.mark.parametrize("bad_pause", [float("nan"), float("inf"), float("-inf"), -0.1])
    def test_run_for_symbol_rejects_non_finite_or_negative_pause_before_side_effects(
        self, tmp_path, bad_pause
    ):
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run_for_symbol as funding_local_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol as funding_s3_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol as usdm_local_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol as usdm_s3_fn,
        )

        start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)

        local_kline_root = tmp_path / "usdm_kline"
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance.iter_usdm_klines") as m_iter,
            pytest.raises(ValueError, match="pause"),
        ):
            usdm_local_fn("BTCUSDT", "1m", str(local_kline_root), start_dt, pause=bad_pause)
        m_iter.assert_not_called()
        assert not local_kline_root.exists()

        local_funding_root = tmp_path / "usdm_funding"
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.iter_funding_rate"
            ) as m_iter,
            pytest.raises(ValueError, match="pause"),
        ):
            funding_local_fn("BTCUSDT", str(local_funding_root), start_dt, pause=bad_pause)
        m_iter.assert_not_called()
        assert not local_funding_root.exists()

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3") as m_parts,
            patch("groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.iter_usdm_klines") as m_iter,
            pytest.raises(ValueError, match="pause"),
        ):
            usdm_s3_fn("BTCUSDT", "1m", "bkt", "usdm_perp_1m_v3.parquet", start_dt, pause=bad_pause)
        m_parts.assert_not_called()
        m_iter.assert_not_called()

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3") as m_parts,
            patch("groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.iter_funding_rate") as m_iter,
            pytest.raises(ValueError, match="pause"),
        ):
            funding_s3_fn("BTCUSDT", "bkt", "usdm_perp_funding_v3.parquet", start_dt, pause=bad_pause)
        m_parts.assert_not_called()
        m_iter.assert_not_called()

    @pytest.mark.parametrize("bad_pause_str", ["nan", "NaN", "inf", "+inf", "-inf", "-0.1"])
    def test_all_5_clis_reject_non_finite_or_negative_pause_before_execution(
        self, tmp_path, monkeypatch, bad_pause_str
    ):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run as run_funding_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run as run_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run as run_usdm_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run as run_usdm_s3,
        )

        monkeypatch.delenv("S3_BUCKET_NAME", raising=False)

        for cli_run, target, argv in (
            (
                run_usdm_local,
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance.run_for_symbol",
                ["--symbol", "BTCUSDT", "--path", str(tmp_path), f"--pause={bad_pause_str}"],
            ),
            (
                run_funding_local,
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.run_for_symbol",
                ["--symbol", "BTCUSDT", "--path", str(tmp_path), f"--pause={bad_pause_str}"],
            ),
            (
                run_usdm_s3,
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.run_for_symbol",
                ["--symbol", "BTCUSDT", f"--pause={bad_pause_str}"],
            ),
            (
                run_funding_s3,
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.run_for_symbol",
                ["--symbol", "BTCUSDT", f"--pause={bad_pause_str}"],
            ),
        ):
            with patch(target) as mock_fn:
                with pytest.raises(SystemExit) as exc:
                    cli_run(argv)
                assert exc.value.code == 1
                mock_fn.assert_not_called()

        with patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols") as m_list:
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main(["--bucket", "bkt", f"--pause={bad_pause_str}"])
            assert exc.value.code == 1
            m_list.assert_not_called()

    def test_negative_zero_pause_accepted_without_sleep(self, tmp_path):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run as run_funding_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance import (
            run_for_symbol as funding_local_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run as run_funding_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
            run_for_symbol as funding_s3_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run as run_usdm_local,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance import (
            run_for_symbol as usdm_local_fn,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run as run_usdm_s3,
        )
        from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
            run_for_symbol as usdm_s3_fn,
        )

        start_dt = datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc)
        end_dt = datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc)
        fake_client = MagicMock()
        fake_client.futures_klines.return_value = []
        fake_client.futures_funding_rate.return_value = []

        mock_sleep = MagicMock()
        assert (
            usdm_local_fn(
                "BTCUSDT",
                "1m",
                str(tmp_path / "kline_neg_zero"),
                start_dt,
                client=fake_client,
                now=end_dt,
                pause=-0.0,
                sleep_fn=mock_sleep,
            )
            == 0
        )
        assert (
            funding_local_fn(
                "BTCUSDT",
                str(tmp_path / "funding_neg_zero"),
                start_dt,
                client=fake_client,
                now=end_dt,
                pause=-0.0,
                sleep_fn=mock_sleep,
            )
            == 0
        )
        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.count_parts_s3",
            return_value=0,
        ):
            assert (
                usdm_s3_fn(
                    "BTCUSDT",
                    "1m",
                    "bkt",
                    "usdm_perp_1m_v3.parquet",
                    start_dt,
                    client=fake_client,
                    now=end_dt,
                    pause=-0.0,
                    sleep_fn=mock_sleep,
                )
                == 0
            )
        with patch(
            "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.count_parts_s3",
            return_value=0,
        ):
            assert (
                funding_s3_fn(
                    "BTCUSDT",
                    "bkt",
                    "usdm_perp_funding_v3.parquet",
                    start_dt,
                    client=fake_client,
                    now=end_dt,
                    pause=-0.0,
                    sleep_fn=mock_sleep,
                )
                == 0
            )
        mock_sleep.assert_not_called()

        for cli_run, target, argv in (
            (
                run_usdm_local,
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance.run_for_symbol",
                ["--symbol", "BTCUSDT", "--path", str(tmp_path), "--pause", "-0.0"],
            ),
            (
                run_funding_local,
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance.run_for_symbol",
                ["--symbol", "BTCUSDT", "--path", str(tmp_path), "--pause", "-0.0"],
            ),
            (
                run_usdm_s3,
                "groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3.run_for_symbol",
                ["--symbol", "BTCUSDT", "--bucket", "bkt", "--pause", "-0.0"],
            ),
            (
                run_funding_s3,
                "groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3.run_for_symbol",
                ["--symbol", "BTCUSDT", "--bucket", "bkt", "--pause", "-0.0"],
            ),
        ):
            with patch(target, return_value=0) as mock_fn:
                with pytest.raises(SystemExit) as exc:
                    cli_run(argv)
                assert exc.value.code == 0
                assert math.isfinite(mock_fn.call_args.kwargs["pause"])
                assert mock_fn.call_args.kwargs["pause"] == 0.0

        with patch(
            "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols",
            return_value=[],
        ):
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main(["--bucket", "bkt", "--pause", "-0.0"])
            assert exc.value.code == 0


class TestAutoUpdateUsdmS3Isolation:
    """Verify root collision and swapped-root rejection in auto_update_usdm_s3."""

    @pytest.mark.parametrize(
        ("price_root", "funding_root"),
        [
            ("shared.parquet", "shared.parquet"),
            ("shared.parquet", "./shared.parquet/"),
            ("a/b/../shared.parquet", "a/shared.parquet"),
            ("shared.parquet", "shared.parquet\\"),
            ("shared.parquet", "Shared.Parquet"),
            ("nested/shared.parquet/", "nested\\./SHARED.PARQUET"),
        ],
    )
    def test_rejects_colliding_roots_when_dataset_all_before_s3(self, price_root, funding_root):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )

        with patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols") as m_list:
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main(
                    [
                        "--bucket",
                        "bkt",
                        "--dataset",
                        "all",
                        "--price-root",
                        price_root,
                        "--funding-root",
                        funding_root,
                    ]
                )
            assert exc.value.code == 1
            m_list.assert_not_called()

    @pytest.mark.parametrize(
        "extra_args",
        [
            ["--dataset", "all", "--price-root", "usdm_perp_funding_v3.parquet", "--funding-root", "usdm_perp_1m_v3.parquet"],
            ["--dataset", "klines", "--price-root", "usdm_perp_funding_v3.parquet"],
            ["--dataset", "klines", "--price-root", "/data/Funding_Rates_V3.parquet/"],
            ["--dataset", "funding", "--funding-root", "usdm_perp_1m_v3.parquet"],
            ["--dataset", "funding", "--funding-root", "dir\\USDM_Prices_V3.parquet\\"],
        ],
    )
    def test_rejects_swapped_roots_before_s3(self, extra_args):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )

        with patch("groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols") as m_list:
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main(["--bucket", "bkt", *extra_args])
            assert exc.value.code == 1
            m_list.assert_not_called()

    @pytest.mark.parametrize(
        "extra_args",
        [
            ["--dataset", "klines", "--price-root", "usdm_perp_1m_v3.parquet", "--funding-root", "usdm_perp_1m_v3.parquet"],
            ["--dataset", "klines", "--price-root", "usdm_perp_1m_v3.parquet", "--funding-root", "prices_v3.parquet"],
            ["--dataset", "funding", "--price-root", "usdm_perp_funding_v3.parquet", "--funding-root", "usdm_perp_funding_v3.parquet"],
            ["--dataset", "funding", "--price-root", "prices_v3.parquet", "--funding-root", "usdm_perp_funding_v3.parquet"],
        ],
    )
    def test_allows_identical_or_unused_inactive_root_on_single_dataset(self, extra_args):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )

        with patch(
            "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols",
            return_value=[],
        ) as m_list:
            with pytest.raises(SystemExit) as exc:
                usdm_auto_main(["--bucket", "bkt", *extra_args])
            assert exc.value.code == 0
            m_list.assert_called_once()


class TestCaseInsensitiveSkipSymbols:
    """Verify --skip-symbols matching is case-insensitive against discovered symbols."""

    def test_auto_update_usdm_s3_skip_symbols_case_insensitive(self, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
            main as usdm_auto_main,
        )

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols",
                return_value=["btcusdt", "EthUsdt", "SOLUSDT"],
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.download_usdm_symbol",
                return_value=1,
            ) as m_dl,
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.count_parts_s3",
                return_value=1,
            ),
            pytest.raises(SystemExit) as exc,
        ):
            usdm_auto_main(
                [
                    "--bucket",
                    "bkt",
                    "--dataset",
                    "klines",
                    "--include-inactive",
                    "--skip-symbols",
                    "BTCUSDT,ethusdt",
                ]
            )
        assert exc.value.code == 0
        m_dl.assert_called_once()
        assert m_dl.call_args.kwargs["symbol"] == "SOLUSDT"
        out = capsys.readouterr().out
        assert "Skipping btcusdt (--skip-symbols)" in out
        assert "Skipping EthUsdt (--skip-symbols)" in out
        assert "Skipped: 2" in out

    def test_auto_update_prices_s3_skip_symbols_case_insensitive(self, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3 import (
            main as spot_s3_main,
        )

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.list_s3_symbols",
                return_value=["btcusdt", "EthUsdt", "SOLUSDT"],
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.download_symbol",
                return_value=1,
            ) as m_dl,
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3.count_parts_s3",
                return_value=1,
            ),
            pytest.raises(SystemExit) as exc,
        ):
            spot_s3_main(
                [
                    "--bucket",
                    "bkt",
                    "--include-inactive",
                    "--skip-symbols",
                    "BTCUSDT,ethusdt",
                ]
            )
        assert exc.value.code == 0
        m_dl.assert_called_once()
        assert m_dl.call_args.kwargs["symbol"] == "SOLUSDT"
        out = capsys.readouterr().out
        assert "Skipping btcusdt (--skip-symbols)" in out
        assert "Skipping EthUsdt (--skip-symbols)" in out
        assert "Skipped: 2" in out

    def test_auto_update_prices_local_skip_symbols_case_insensitive(self, tmp_path, capsys):
        from groai_fi_datastore_shared.Binance.cli.auto_update_prices import (
            main as spot_local_main,
        )

        exchange_dir = tmp_path / "prices_v3.parquet" / "exchange=Binance"
        for sym in ("btcusdt", "EthUsdt", "SOLUSDT"):
            (exchange_dir / f"symbol={sym}").mkdir(parents=True)

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices.get_last_date",
                return_value=datetime(2024, 1, 1),
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.auto_update_prices.download_symbol",
                return_value=True,
            ) as m_dl,
            pytest.raises(SystemExit) as exc,
        ):
            spot_local_main(
                [
                    "--path",
                    str(tmp_path / "prices_v3.parquet"),
                    "--include-inactive",
                    "--skip-symbols",
                    "BTCUSDT,ethusdt",
                ]
            )
        assert exc.value.code == 0
        m_dl.assert_called_once()
        assert m_dl.call_args.args[0] == "SOLUSDT"
        out = capsys.readouterr().out
        assert "Skipping btcusdt (--skip-symbols)" in out
        assert "Skipping EthUsdt (--skip-symbols)" in out
        assert "Skipped: 2" in out
