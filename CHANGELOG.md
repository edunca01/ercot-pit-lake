# Changelog

Format: [Keep a Changelog](https://keepachangelog.com). Versioning: SemVer on the lake contract
(`lake-vX.Y.Z`, docs/CONTRACT.md §1). Curated-schema changes always go under **Schema**.

## [Unreleased]

### Added
- `extra_watches` and `report_sections` entries accept `bucket_parameter`, the name of an SSM
  parameter holding the bucket, as an alternative to `bucket` (not both), so a public config
  need not name another system's bucket. Terraform resolves the parameter at plan time, grants
  the read on the resolved bucket and key and passes the name to the Lambdas; entries that
  use `bucket` or neither are unchanged. `config.yaml` now documents the freshness cadence
  and what `stale_after_min` can sensibly be.
- Each product has `lookback_min` (default 60). The daily report shows the count of documents
  taken late over the last 24 hours, and the run summary and manifest carry `late_docs` and `late_failed`.
- `config.yaml` watches the paper battery's heartbeat (`battery-paper-run`: `manifests/paper/latest.json`, field `run_at`, stale after 1800 minutes) by `bucket_parameter`.
- `config.yaml` watches the day-ahead forecast's heartbeat (`forecaster-dam-published`: `manifests/dam-hb-north/latest.json`, field `last_posted_at`, stale after 1560 minutes) and adds its report section (`reports/dam-hb-north/daily.json`), both by `bucket_parameter`.
- Each `extra_watches` entry has its own CloudWatch alarm (`<prefix>-watch-<name>-stale`) on its existing `FreshnessMinutes` series, with its `stale_after_min` as threshold, 3 of 3 five-minute periods, missing data breaching; no new metric. The entry takes an `owner` (the repository that owns the object), required for a watch outside the lake's bucket and named in the alarm. The observability module takes a `watches` map.
- `scripts/coverage.py` prints, per product and day, the intervals expected against present and the missing starts, and with `--repair` the posting windows that would repair missing 15-minute documents.

### Changed
- A watch no longer counts into `StaleProducts`: it is the lake's own products only, so a consumer's stale heartbeat leaves the lake's data alarm alone. A watch's `FreshnessMinutes` is emitted only when it has an age, as before.
- The seven-day load forecast, wind and solar reports (`np3-565-cd`, `np4-732-cd`,
  `np4-737-cd`) now hold every hourly posting from 2025-12-01, backfilled from ERCOT's archive.
  Their catalog `collected_from` moves from 2026-09-17 to 2025-12-01T06:00:00Z.
- ADR 0009 accepted: a family of point-in-time lakes (`docs/adr/0009-a-family-of-point-in-time-lakes.md`).

### Fixed
- A posting that ERCOT listed only after a later-stamped posting had been ingested was skipped
  for good, leaving one interval absent for every settlement point. A scheduled run now lists
  `lookback_min` before the watermark and ingests every document whose raw object is absent
  (one listing of the day's raw prefix per run), logs a warning for each such late document,
  and never moves the watermark back. A late document's raw object is written after its curated
  rows, so a failed attempt is retried by the next run, and a late document that fails is logged
  and counted without holding back newer ones. `docs/CONTRACT.md` §7 says what such rows look like to a
  reader.
- The solar production report (`np4-737-cd`) labels the spring-forward hour (01:00 CST to
  03:00 CDT) hour ending 03:00, where the other hourly reports call it 02:00. Ingestion
  refused those postings as naming a time that does not exist; both labels now give the same
  `interval_start`. A posting that used both would repeat a business key and is still refused.
- The pipeline's reads of a small JSON object (a manifest) retry once when a concurrent
  overwrite hands back two versions spliced together. Before, the freshness check could fail
  on such a read and publish nothing for that run. No curated data or contract changes.

## [1.0.0] - 2026-09-30

The first public release: the lake contract 1.0.0 (`docs/CONTRACT.md`) and the `ercot-lake`
read library, tagged `lake-v1.0.0`.

### Schema
- Three curated tables, `spp`, `mcpc` and `series`, schema version 1, holding ten products:
  day-ahead and real-time settlement point prices, day-ahead and real-time ancillary-service
  clearing prices, SCED LMPs and system lambda, the seven-day load forecast, wind and solar
  production (actual and forecast), and actual load by weather zone.
- Every row carries `interval_start`, `posted_at` and `ingested_at`. A business key appears
  at most once per posting (ingestion refuses a posting that repeats one), so the
  point-in-time read (`posted_at <= as_of`, latest posting per key) is deterministic.
- `manifests/<product>/latest.json` and `manifests/_catalog.json`; a product removed from
  collection stays in the catalog as `live: false` while the lake holds its data.
- SSM parameters under `/ercot-pit-lake/` for consumers in the same account.

### Added
- `ercot-lake`: `LakeReader` (point-in-time reads by date or range and `postings`, `as_of`
  required, pyarrow results, local or S3 through DuckDB), the contract module, CT/UTC helpers
  and the catalog model.
- Ingestion from ERCOT's archive documents, live and backfill through one loop (archive,
  monthly bundles, the yearly RT clearing-price workbook), with watermarks, immutable raw
  postings, strict DST handling and schema-drift errors. Products are declared in
  `config.yaml`, each tested against a committed sample.
- Compaction of small curated files without changing a row, resuming across runs; `make
  verify` checks any lake against the contract.
- Freshness metrics for every product and for declared heartbeats of other systems, two
  alarms, and a daily report with sections other systems can fill; email and Slack optional.
- Terraform modules for storage, compute, observability and CI roles, an example root, and
  tests against a mocked AWS provider; the Lambda container image.
- ADRs 0001-0008.
