## Agent skills

### Issue tracker

GitHub Issues in `groai-fi/Datastore.shared` via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` + `docs/adr/` at the repo root). See `docs/agents/domain.md`.

## Repo contracts & downstream consumers

- **Parquet v3 contract**: Read `PRICE_PARQUET_V3_SPEC.md` before changing any dataset schema, S3 path, DuckDB query, or Parquet reader/writer.
- **Repo rules**: `.agents/rules/unit-test-discipline-and-failure-sop.md` (testing, `ruff`, `*_test.parquet` isolation) and `.agents/rules/data-pipeline-and-s3-guardrails.md` (target isolation, S3 staging/deletion safety, fail-fast catch-up, public-repo hygiene).
- **Downstream consumers**: `groai-fi/price-oracle-lf` (Railway `0 */8 * * *` Spot & USD-M crons importing `groai-fi-datastore-shared` via GHCR image; check `../price-oracle-lf/service/sync.py` & `../price-oracle-lf/service/usdm_sync.py` before altering helper/CLI signatures, and follow `.agents/rules/data-pipeline-and-s3-guardrails.md` §6 + `.agents/skills/release-datastore-shared/SKILL.md` to keep `price-oracle-lf` synced on new releases) and `aiartinc/kf3d-ou-stat-arb-cpp` (consumes `binance-resample-usdm` `15m`/`1h`/`4h`/`1d` outputs).
