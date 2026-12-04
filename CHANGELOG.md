# Changelog

## [2.0.0] - 2026-12-04
Rebuilt around a realistic card-payments use case.

### Added
- Five upstream feeds with injected, ground-truth-tracked defects (CDC replays, late arrivals, lifecycle events,
  FX gaps, schema drift, partial files, settlement breaks).
- Medallion pipeline (bronze/silver/gold/meta) with data contracts, batch watermarking and idempotent reruns.
- SCD Type 2 customer dimension from CDC; point-in-time fact join; ASOF FX conversion with fallback.
- Ledger vs card-network settlement reconciliation with tolerance.
- DQ engine: 15 check types, YAML rule packs per layer, severities, DQ dimensions, persisted results.
- Partition-checksum reconciliation, SCD2 integrity, schema match and volume anomaly checks.
- HTML scorecard and Markdown CI job summary.
- 70 tests: unit, ground-truth integration, operational (idempotency, watermark, quality gate) and fault injection.
- CI with lint, Python version matrix, coverage, nightly run; Dockerfile, Makefile, pre-commit.

### Fixed
- Same-timestamp CDC events produced zero-length SCD2 versions (caught by `scd2_integrity`).
- Freshness rule allowed one day of lag (caught by fault injection).
- Non-deterministic floating-point KPI sums across reruns (caught by the idempotency test).

## [1.0.0] - 2026-12-04
- Initial ETL data quality framework: CSV → star schema, YAML rules, reconciliation tests.
