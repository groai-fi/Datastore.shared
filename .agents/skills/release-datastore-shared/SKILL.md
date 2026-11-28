---
name: release-datastore-shared
description: >-
  Release checklist for bumping groai-fi-datastore-shared, verifying PyPI packaging,
  tagging vX.Y.Z, and optionally rolling the new release out to groai-fi/price-oracle-lf
  via GHCR. Use when the user asks to bump/patch a version, prepare a release,
  tag/publish to PyPI, or upgrade price-oracle-lf after a Datastore.shared release.
---

# Release `groai-fi-datastore-shared` (& Optional `price-oracle-lf` Rollout)

## 1. Sync Version & Lockfile
1. Bump `version = "X.Y.Z"` in `pyproject.toml` and `__version__ = "X.Y.Z"` in `src/groai_fi_datastore_shared/__init__.py` (must stay identical).
2. Refresh `uv.lock`: `uv lock` (or `uv sync --extra dev` so local editable metadata matches).

## 2. Sync Changelog, Docs & CLI Exports
1. Add a dated `## vX.Y.Z (YYYY-MM-DD)` entry at the top of `CHANGELOG.md` (always include the release date).
2. If CLIs, flags, or S3 schemas changed, verify `README.md`, `PRICE_PARQUET_V3_SPEC.md`, `src/groai_fi_datastore_shared/Binance/cli/README.md`, and `src/groai_fi_datastore_shared/Binance/cli/__init__.py` (`__all__` and module docstring) are aligned.

## 3. Run Release Verification Gates
Run all gates after the final edit:
```bash
make test && make lint && uv build
```
Verify:
1. `make test` exits `0` (`0 failed`; `@pytest.mark.integration` deselected).
2. `make lint` exits `0` (`All checks passed!`).
3. `uv build` succeeds; inspect `dist/` archives (`python3 -m zipfile -l dist/*.whl` and `tar -tzf dist/*.tar.gz`) to confirm zero `.DS_Store`, `*.pkl`, or `.env*` files.
4. Check runtime version parity:
   ```bash
   uv run python -c "import importlib.metadata, groai_fi_datastore_shared as p; assert p.__version__ == importlib.metadata.version('groai-fi-datastore-shared'); print(p.__version__)"
   ```
5. Smoke-check all CLI entrypoints registered in `pyproject.toml` with `--help`.
6. *(Optional when live verification is requested)* Run `make test-integration` against isolated `*_test.parquet` prefixes and confirm zero leftover test keys.

## 4. Commit, Tag & Publish (`PyPI` OIDC)
Wait for explicit user approval before staging/committing:
1. Stage only release-scoped files by explicit path and commit (`release(binance): bump version to vX.Y.Z`).
2. Create an annotated `v`-prefixed tag matching `.github/workflows/publish.yml` (`git tag -a vX.Y.Z -m "vX.Y.Z"`).
3. Push branch and tag (`git push origin main vX.Y.Z`) when instructed — `.github/workflows/publish.yml` runs the Python `3.9`/`3.11`/`3.12` matrix and publishes to PyPI via OIDC (`UV_PUBLISH_TOKEN` is not needed in Actions).

## 5. Optional Downstream Rollout (`../price-oracle-lf`)
Once `vX.Y.Z` is live on PyPI (only if the user asks to upgrade `price-oracle-lf`):
1. In `../price-oracle-lf`, update `groai-fi-datastore-shared>=X.Y.Z` in `pyproject.toml`, bump `price-oracle-lf` `version`, and run `uv lock --upgrade-package groai-fi-datastore-shared`.
2. Run offline tests (`make test`) and update `README.md` / `CHANGELOG.md` if CLI/version refs changed.
3. After user-approved commit + `vA.B.C` tag push, `.github/workflows/publish-ghcr.yml` builds and pushes `ghcr.io/groai-fi/price-oracle-lf:vA.B.C` and `:latest` via `GITHUB_TOKEN` (no `RAILWAY_TOKEN` secret required).
4. Only run `make railway-plan` / `make railway-apply` if `.railway/railway.ts` infrastructure config changed.
