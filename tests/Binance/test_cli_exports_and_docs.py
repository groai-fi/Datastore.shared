"""Offline unit tests for Binance CLI package exports, docstrings, and v0.3.0 documentation sync."""

from __future__ import annotations

import importlib
import re
import types
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"
CLI_DIR = REPO_ROOT / "src" / "groai_fi_datastore_shared" / "Binance" / "cli"


def _parse_pyproject_fallback(text: str) -> dict[str, object]:
    """Minimal stdlib-only TOML reader for [project].version and [project.scripts] on Python < 3.11."""
    section = ""
    version = ""
    scripts: dict[str, str] = {}

    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            section = line[1:-1].strip()
            continue
        if "=" not in line:
            continue
        key, raw_val = (part.strip() for part in line.split("=", 1))
        match = re.match(r'^["\']([^"\']*)["\']$', raw_val)
        if not match:
            continue
        val = match.group(1)
        if section == "project" and key == "version":
            version = val
        elif section == "project.scripts":
            scripts[key] = val

    return {"project": {"version": version, "scripts": scripts}}


def _load_pyproject() -> dict[str, object]:
    raw_text = PYPROJECT_PATH.read_text(encoding="utf-8")
    try:
        import tomllib  # type: ignore[import-not-found]
    except ModuleNotFoundError:
        return _parse_pyproject_fallback(raw_text)
    return tomllib.loads(raw_text)


def _get_registered_scripts() -> dict[str, str]:
    data = _load_pyproject()
    project = data["project"]
    assert isinstance(project, dict)
    scripts = project["scripts"]
    assert isinstance(scripts, dict)
    return {str(k): str(v) for k, v in scripts.items()}


def test_pyproject_fallback_parser_matches_expected_structure() -> None:
    parsed = _parse_pyproject_fallback(PYPROJECT_PATH.read_text(encoding="utf-8"))
    project = parsed["project"]
    assert isinstance(project, dict)
    assert project["version"] == "0.3.2"
    scripts = project["scripts"]
    assert isinstance(scripts, dict)
    assert len(scripts) == 17
    assert scripts["binance-download-price"] == "groai_fi_datastore_shared.Binance.cli.download_price_binance:run"
    assert scripts["binance-auto-update-usdm-s3"] == "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3:main"
    assert scripts["binance-resample-usdm"] == "groai_fi_datastore_shared.Binance.cli.usdm_resample:run"


def test_cli_all_exports_all_modules_sorted() -> None:
    from groai_fi_datastore_shared.Binance import cli

    expected_modules = sorted(
        p.stem for p in CLI_DIR.glob("*.py") if not p.name.startswith("__")
    )
    assert len(expected_modules) == 20
    assert cli.__all__ == expected_modules
    assert cli.__all__ == sorted(cli.__all__)


def test_cli_star_import_and_entrypoints_resolve() -> None:
    from groai_fi_datastore_shared.Binance import cli

    namespace: dict[str, object] = {}
    exec("from groai_fi_datastore_shared.Binance.cli import *", {}, namespace)

    for module_name in cli.__all__:
        assert module_name in namespace
        assert isinstance(namespace[module_name], types.ModuleType)

    scripts = _get_registered_scripts()
    assert len(scripts) == 17
    for command, target in scripts.items():
        mod_path, attr_name = target.split(":", 1)
        mod = importlib.import_module(mod_path)
        fn = getattr(mod, attr_name)
        assert callable(fn), f"CLI entrypoint {command} ({target}) is not callable"


def test_cli_docstring_documents_all_registered_scripts() -> None:
    from groai_fi_datastore_shared.Binance import cli

    doc = cli.__doc__ or ""
    scripts = _get_registered_scripts()
    for command, target in scripts.items():
        assert command in doc, f"Missing CLI command {command!r} in cli.__doc__"
        short_target = target.rsplit(".", 1)[-1]
        assert short_target in doc, f"Missing entrypoint target {short_target!r} for {command!r} in cli.__doc__"


def test_download_price_binance_s3_no_duckdb_copy_claims(capsys: pytest.CaptureFixture[str]) -> None:
    from groai_fi_datastore_shared.Binance.cli import download_price_binance_s3

    src_path = CLI_DIR / "download_price_binance_s3.py"
    src_text = src_path.read_text(encoding="utf-8")
    mod_doc = download_price_binance_s3.__doc__ or ""

    for forbidden in ("DuckDB COPY", "via DuckDB"):
        assert forbidden not in mod_doc, f"Stale {forbidden!r} found in module docstring"
        assert forbidden not in src_text, f"Stale {forbidden!r} found in download_price_binance_s3.py"

    assert "write_parquet_to_s3" in mod_doc
    assert "PyArrow" in mod_doc

    with pytest.raises(SystemExit) as exc_info:
        download_price_binance_s3.parse_arguments(["--help"])
    assert exc_info.value.code == 0

    help_text = capsys.readouterr().out
    assert "via DuckDB" not in help_text
    assert "DuckDB COPY" not in help_text
    assert "PyArrow" in help_text


def test_changelog_documents_v030_and_wave1() -> None:
    import groai_fi_datastore_shared

    project = _load_pyproject()["project"]
    assert isinstance(project, dict)
    assert groai_fi_datastore_shared.__version__ == project["version"] == "0.3.2"

    changelog = (REPO_ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    assert "## v0.3.0" in changelog
    assert "## v0.3.1 (2026-11-28)" in changelog
    assert "## v0.3.2 (2026-11-29)" in changelog

    required_tokens = (
        "binance-download-usdm-perp-1m",
        "binance-download-usdm-perp-funding",
        "usdm_perp_1m_v3.parquet",
        "usdm_perp_funding_v3.parquet",
        "binance-auto-update-usdm-s3",
        "PERPETUAL",
        "binance-backfill-fix-s3",
        "--pause",
        "--start-date",
        "--end-date",
        ".staging.part.",
        "validate_symbol_scoped_keys",
        "test_monkey_robustness.py",
        "BacktestOrder.py",
    )
    for token in required_tokens:
        assert token in changelog, f"CHANGELOG.md missing v0.3.0 / Wave 1-2 detail: {token!r}"


def test_merge_and_backfill_docstrings_describe_staging_promotion() -> None:
    from groai_fi_datastore_shared.Binance.cli import (
        backfill_fix_s3,
        merge_parquet_prices_s3,
    )

    for mod in (merge_parquet_prices_s3, backfill_fix_s3):
        doc = mod.__doc__ or ""
        assert ".staging.part." in doc, f"{mod.__name__} docstring missing staging artifact workflow"
        assert "copy_s3_object" in doc, f"{mod.__name__} docstring missing copy_s3_object promotion"
        assert "MIN(date)" in doc and "MAX(date)" in doc, (
            f"{mod.__name__} docstring missing MIN(date)/MAX(date) validation"
        )


def test_readme_v030_sync() -> None:
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

    # Local binance-download-price example must include required --start_date
    dl_lines = [line for line in readme.splitlines() if line.strip().startswith("binance-download-price ")]
    assert dl_lines, "README.md missing binance-download-price example"
    assert "--start_date" in dl_lines[0]

    # Local binance-auto-update documents --skip-symbols and --include-inactive
    auto_idx = readme.index("binance-auto-update --exchange")
    local_auto_window = readme[max(0, auto_idx - 250) : auto_idx + 120]
    assert "--skip-symbols" in local_auto_window
    assert "--include-inactive" in local_auto_window

    # S3 CLI docs include binance-backfill-fix-s3 and date-range removal flags
    assert "binance-backfill-fix-s3" in readme
    assert "--start-date" in readme
    assert "--end-date" in readme
    assert "--dry-run" in readme

    # Python API example uses valid BinanceClient(key, secret, ...) signature
    assert "BinanceClient(config)" not in readme
    assert "BinanceClient(" in readme

    # Release checklist includes __init__.py, CHANGELOG.md, and make lint && make test
    checklist_start = readme.index("To release a new version:")
    checklist = readme[checklist_start:]
    assert "pyproject.toml" in checklist
    assert "src/groai_fi_datastore_shared/__init__.py" in checklist
    assert "CHANGELOG.md" in checklist
    assert "make lint" in checklist
    assert "make test" in checklist


def test_price_parquet_v3_spec_v030_sync() -> None:
    spec = (REPO_ROOT / "PRICE_PARQUET_V3_SPEC.md").read_text(encoding="utf-8")

    # Rule 8 clarifies 1M monthly resume applies only to lower-level Python API
    rule8_start = spec.index("### Rule 8")
    rule9_start = spec.index("### Rule 9")
    rule8_text = spec[rule8_start:rule9_start]
    assert "Python API" in rule8_text
    assert "1m`-only" in rule8_text or "1m-only" in rule8_text

    # Canonical Writers must not say Direct DuckDB COPY is permitted for read/merge
    assert "Direct `DuckDB COPY` is **only** permitted for read/merge" not in spec
    assert "Direct DuckDB COPY is only permitted for read/merge" not in spec

    # Code References table must document Wave 1 & v0.3.0 modules/helpers
    refs_start = spec.index("## Code References")
    refs_text = spec[refs_start:]
    for expected in (
        "auto_update_usdm_s3.py",
        "get_active_usdm_symbols",
        "cli/shared.py",
        "cli/backfill_fix_s3.py",
        "_sql_quote",
        "_sql_ident",
    ):
        assert expected in refs_text, f"PRICE_PARQUET_V3_SPEC.md Code References missing {expected!r}"


def test_price_parquet_v3_spec_code_references_exist() -> None:
    spec = (REPO_ROOT / "PRICE_PARQUET_V3_SPEC.md").read_text(encoding="utf-8")
    offending_lines = [
        f"L{idx}: {line}"
        for idx, line in enumerate(spec.splitlines(), start=1)
        if "run_for_all" in line
    ]
    assert not offending_lines, (
        "PRICE_PARQUET_V3_SPEC.md must not cite non-existent symbol 'run_for_all': "
        f"{offending_lines}"
    )

    refs_start = spec.index("## Code References")
    refs_text = spec[refs_start:]

    file_to_module = {
        "schema.py": "groai_fi_datastore_shared.Binance.schema",
        "BinanceFuturesDownloader.py": "groai_fi_datastore_shared.Binance.BinanceFuturesDownloader",
        "cli/s3_utils.py": "groai_fi_datastore_shared.Binance.cli.s3_utils",
        "cli/parquet_v3_utils.py": "groai_fi_datastore_shared.Binance.cli.parquet_v3_utils",
        "cli/shared.py": "groai_fi_datastore_shared.Binance.cli.shared",
        "cli/merge_parquet_prices_s3.py": "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3",
        "cli/backfill_fix_s3.py": "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3",
        "cli/auto_update_usdm_s3.py": "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3",
        "cli/download_price_binance_s3.py": "groai_fi_datastore_shared.Binance.cli.download_price_binance_s3",
        "cli/remove_symbol_s3.py": "groai_fi_datastore_shared.Binance.cli.remove_symbol_s3",
        "cli/usdm_resample.py": "groai_fi_datastore_shared.Binance.cli.usdm_resample",
    }

    parsed_rows: dict[str, list[str]] = {}
    for line in refs_text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("|"):
            continue
        cells = [cell.strip() for cell in stripped.strip("|").split("|")]
        if len(cells) < 3:
            continue
        file_ref = cells[1].strip("`")
        if file_ref not in file_to_module:
            continue
        symbols = re.findall(r"`(?:schema\.)?([A-Za-z_][A-Za-z0-9_]*)(?:\([^)]*\))?`", cells[0])
        assert symbols, f"No symbols parsed from Code References row for {file_ref}"
        parsed_rows.setdefault(file_ref, []).extend(symbols)

    assert set(parsed_rows) == set(file_to_module)

    for file_ref, symbols in parsed_rows.items():
        mod = importlib.import_module(file_to_module[file_ref])
        for sym in symbols:
            assert hasattr(mod, sym), (
                f"PRICE_PARQUET_V3_SPEC.md cites {sym!r} in {file_ref}, "
                f"but {file_to_module[file_ref]} has no attribute {sym!r}"
            )

    assert set(parsed_rows["cli/auto_update_usdm_s3.py"]) == {"main", "parse_arguments"}

    expected_key_symbols = {
        "cli/auto_update_usdm_s3.py": ("main", "parse_arguments"),
        "cli/shared.py": (
            "validate_spot_only_target",
            "validate_usdm_kline_target",
            "validate_usdm_funding_target",
            "normalize_target_root",
            "validate_non_negative_finite",
            "parse_skip_symbols",
            "get_active_spot_symbols",
        ),
        "cli/s3_utils.py": (
            "write_parquet_to_s3",
            "get_max_date_s3",
            "count_rows_s3",
            "get_date_bounds_s3",
            "get_count_and_bounds_s3",
            "validate_s3_segment",
            "validate_s3_root",
            "validate_symbol_scoped_prefix",
            "validate_symbol_scoped_keys",
            "copy_s3_object",
            "_sql_quote",
            "_sql_ident",
        ),
        "BinanceFuturesDownloader.py": (
            "download_usdm_klines",
            "iter_usdm_klines",
            "download_funding_rate",
            "iter_funding_rate",
            "get_active_usdm_symbols",
            "interval_to_timedelta",
            "next_kline_start",
            "_validate_non_negative_finite",
        ),
        "cli/parquet_v3_utils.py": (
            "ensure_utc",
            "build_v3_parquet_table",
            "write_parquet_v3_local",
        ),
        "cli/backfill_fix_s3.py": ("run_for_symbol",),
        "cli/remove_symbol_s3.py": ("remove_date_range_for_symbol", "run"),
        "cli/usdm_resample.py": (
            "resample_usdm",
            "detect_missing_bar_gaps",
            "export_kf3d_csv",
            "build_resample_sql",
            "run",
        ),
    }
    for file_ref, req_syms in expected_key_symbols.items():
        mod = importlib.import_module(file_to_module[file_ref])
        for sym in req_syms:
            assert hasattr(mod, sym)
            assert sym in parsed_rows[file_ref]


def test_cli_readme_v030_sync() -> None:
    cli_readme = (CLI_DIR / "README.md").read_text(encoding="utf-8")

    for forbidden in (
        "DuckDB COPY",
        "/Users/hamiltonwang/",
        "3rd_party/Binance/entry/",
        "test_download_price_binance",
        "auto_update-s3",
        "README_MODULARIZATION.md",
    ):
        assert forbidden not in cli_readme, f"Stale {forbidden!r} found in Binance/cli/README.md"

    scripts = _get_registered_scripts()
    for command in scripts:
        assert command in cli_readme, f"Binance/cli/README.md missing CLI command {command!r}"
