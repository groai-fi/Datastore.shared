# groai-fi-datastore-shared Makefile
# Usage: make <target>

.PHONY: help install install-dev build publish publish-test clean test test-cov test-integration lint lint-all format

# ── Meta ─────────────────────────────────────────────────────────────────────
help:  ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ── Setup ─────────────────────────────────────────────────────────────────────
install:  ## Install package (production deps)
	uv sync

install-dev:  ## Install package with dev/test extras
	uv sync --extra dev

# ── Testing ───────────────────────────────────────────────────────────────────
test:  ## Run offline unit tests (excludes @pytest.mark.integration)
	uv run --extra dev pytest tests/ -v --tb=short -m "not integration"

test-integration:  ## Run live Binance/S3 integration tests
	uv run --extra dev pytest tests/ -v --tb=short -m integration

test-cov:  ## Run offline tests with coverage report
	COVERAGE_CORE=pytrace uv run --extra dev pytest tests/ -v -m "not integration" --cov=src/groai_fi_datastore_shared --cov-report=term-missing

# ── Code quality ─────────────────────────────────────────────────────────────
lint:  ## Run ruff linter (excludes untouched legacy files configured in pyproject.toml)
	uv tool run ruff check src/ tests/ conftest.py

lint-all:  ## Run ruff linter across all files including legacy modules
	uv tool run ruff check --no-force-exclude $$(find src tests -name '*.py' | sort) conftest.py

format:  ## Format code with ruff
	uv tool run ruff format src/ tests/ conftest.py

# ── Build & Publish ───────────────────────────────────────────────────────────
build:  ## Build wheel and sdist into dist/
	uv build

publish: build  ## Publish to PyPI (requires UV_PUBLISH_TOKEN env var)
	uv publish

publish-test: build  ## Publish to TestPyPI
	uv publish --publish-url https://test.pypi.org/legacy/

# ── Cleanup ───────────────────────────────────────────────────────────────────
clean:  ## Remove build artifacts
	rm -rf dist/ *.egg-info/ .pytest_cache/ .ruff_cache/ htmlcov/ .coverage
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
