# LACOE Enterprise Data Platform

Scaffold for the LACOE data platform: ingestion → Bronze → dbt (Silver/Gold) → Power BI.

Architecture is **hybrid** (confirmed by LACOE): Databricks handles ingestion, transformation and ML; Fabric/Power BI handles reporting over Gold. See [docs/PLAN.md](docs/PLAN.md) and [docs/PLAN_FABRIC_SERVING.md](docs/PLAN_FABRIC_SERVING.md).

| Folder | Purpose | Status |
|---|---|---|
| `lacoe_dbt/` | dbt-databricks project: staging, identity resolution, Gold dimensions and facts | Scaffolded (SIS sample domain) |
| `ingestion/` | Config-driven ingestion framework (feed YAML, adapters, Auto Loader Bronze writer) | Not started |

## Layers

```
Sources -> (Data Factory / adapters) -> landing Volume -> Bronze (Delta, append-only)
        -> Silver: dbt staging (typed, deduped) + intermediate (identity)
        -> Gold: dbt marts (dims + facts, contracts enforced)      [Databricks]
        -> Fabric (shortcut / mirrored catalog) -> semantic models -> Power BI
```

## Getting started (dbt)

```bash
cd lacoe_dbt
python -m venv .venv && source .venv/Scripts/activate   # Windows Git Bash
pip install -r requirements.txt
cp profiles.yml.example ~/.dbt/profiles.yml              # then fill env vars
export DBX_HOST=... DBX_HTTP_PATH=... DBX_CLIENT_ID=... DBX_CLIENT_SECRET=...
dbt deps
dbt parse
dbt build --select +fact_attendance_daily
```

## Conventions

- Names: `stg_<source>__<entity>`, `int_<subject>_<verb>`, `dim_*`, `fact_*`.
- Staging: 1:1 with a Bronze table, cast/rename/dedup only. No joins, no business logic.
- Marts never reference `source()` directly.
- Every Gold model declares its grain in the description and has an enforced contract.
- Joins to dimensions use surrogate keys.
- PII columns carry `meta: {pii: true, classification: ferpa}` in YAML.
- Bronze is read only by the pipeline service principal.

## Assumptions to confirm

- Source bronze tables (`bronze_sis.*`) and their column names are placeholders. Replace them
  after the Phase 0 source inventory.
- Student key = CALPADS SSID. Confirm identifier availability per source.
- School key = CDS code.
- dbt is not named in the LACOE job posting. Treat it as a proposal until confirmed.
- How Gold reaches Fabric (shortcut, mirrored catalog or copy) is decided by a spike. See the plan.
- Snapshot YAML syntax requires dbt Core 1.9+. Column tag/mask configs depend on the
  `dbt-databricks` version.
