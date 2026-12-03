# lacoe-ingest

Config-driven ingestion: **source -> adapter -> landing Volume -> Auto Loader -> Bronze Delta**.

```
feeds/<source>/<feed>.yml        one YAML per feed = the single source of truth
src/lacoe_ingest/
  config.py                      pydantic validation, ${env} substitution
  adapters/                      jdbc | sftp | rest_api | external_drop  (extract only)
  bronze/                        Auto Loader writer + standard metadata columns
  quality/checks.py              freshness, min rows, row-drop, rescued-data gates (pure functions)
  obs/state.py                   watermarks + run log
  runner.py                      run-feed CLI (run a feed, or --validate all configs)
ddl/ops.sql                      control tables (ops.ingest_watermarks, ops.ingest_runs)
databricks.yml                   Asset Bundle: wheel + job per source system
tests/                           config, quality gates, adapters (no Spark or network needed)
```

## Design rules

1. Everything lands as files in a Unity Catalog Volume, then **one** Auto Loader path writes Bronze. The landed files are the replayable raw record.
2. Adapters only extract. They know nothing about what data means.
3. Bronze is append-only and loosely typed (text formats as strings; JDBC columns cast to string). Cleaning, typing, and dedup belong in dbt staging.
4. Adding a feed = adding a YAML file. New code is needed only for a new source *type*.
5. Credentials are never in config: a feed names a `connection`, which is a secret scope (back it with Key Vault).
6. The watermark advances right after files are durably landed. If the Bronze load then fails, the next run's Auto Loader picks the landed files up, so nothing is lost or re-pulled.

## Bronze columns

`_source_system`, `_feed`, `_file_path`, `_file_modified_at`, `_ingested_at`, `_batch_id`, plus `_rescued_data` from Auto Loader.
These match what the dbt staging models read (`_ingested_at`, `_file_modified_at`, `_batch_id`).

## Develop

```bash
cd ingestion
python -m venv .venv && source .venv/Scripts/activate
pip install -e ".[dev]"
pytest
run-feed --validate --env dev --feeds-dir feeds
```

Run a feed on Databricks (via the bundle job, or a notebook): `run-feed --env dev --feed sis_enrollment --feeds-dir <path>`.

## Setup per environment

1. Run `ddl/ops.sql` (replace `${env}`), plus the landing/bronze schema and volume statements at its bottom.
2. Create secret scopes per connection: `sis_replica` (`jdbc_url`, `user`, `password`), `sis_sftp` (`host`, `username`, `password` or `private_key`, optional `port`).
3. Install the JDBC driver for each relational source on the cluster/environment.
4. `databricks bundle validate` then `databricks bundle deploy -t dev`.

## Known gaps / to verify

- **Nothing here has been run against Databricks.** Unit tests cover config, quality gates, and adapter logic; the Spark/Auto Loader paths and the bundle YAML need a first run in a dev workspace.
- Feeds are placeholders (tables, columns, connection names). Replace them after source discovery.
- JDBC: there is no overlap window on the watermark. If the source can commit rows with older timestamps than already-seen rows, add an overlap and let dbt dedup absorb it.
- JDBC lands string-cast columns. Dates/timestamps arrive in Spark's default string format; keep dbt staging parse patterns aligned with it (`yyyy-MM-dd` vs `yyyy-MM-dd HH:mm:ss`).
- Prefer Lakeflow Connect / CDC or Data Factory copy where available; this JDBC adapter is the fallback. If Data Factory owns extraction, it just writes to the landing path and this framework starts at Auto Loader (`external_drop`).
- Not yet built: PGP decryption step, replay job, alert wiring (email/Teams), CI to deploy the bundle.
