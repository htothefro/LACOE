# Fabric-Native Variant: Ingestion and dbt Design

Companion to [PLAN.md](PLAN.md), section 1 (option B). Use this if LACOE standardizes on Microsoft Fabric/OneLake instead of Databricks. The dimensional model (PLAN.md section 4), identity rules, security principles and delivery sequence do not change. Only the tooling underneath does.

> Fabric changes quickly. Feature names, GA status and adapter capabilities below are from general knowledge and **must be verified against current Microsoft and dbt documentation** before committing to a design. Items most likely to have moved are marked (verify).

## 1. Concept mapping

| Concern | Databricks design (current repo) | Fabric-native equivalent |
|---|---|---|
| Storage | ADLS Gen2 + Unity Catalog Volumes | OneLake: a Lakehouse `Files` area for landing, `Tables` for Delta |
| Catalog / governance | Unity Catalog | Fabric workspaces and items, OneLake security, Purview for classification and lineage |
| Environments | Catalog per env (dev/test/prod) | Workspace per env (and per layer, if isolation is needed), promoted with deployment pipelines |
| File ingestion | Auto Loader (`cloudFiles`) | Pipeline Copy activity to `Files/`, then a Spark notebook that loads new files incrementally (checkpointed Structured Streaming `availableNow` or a manifest table) |
| Relational ingestion | JDBC adapter / Lakeflow Connect | **Mirroring** where the source is supported, otherwise Copy activity with a watermark (verify supported sources) |
| API ingestion | Python REST adapter | Notebook or Data Factory REST connector for simple cases. Keep a shared Python library for pagination/retry/rate-limit |
| SFTP | Paramiko adapter | Data Factory SFTP connector (Copy activity) |
| Orchestration | Lakeflow Jobs + Asset Bundles | Fabric Data Factory pipelines |
| Secrets | Secret scopes -> Key Vault | Key Vault references in connections. Workspace identity or service principals |
| Transform engine | dbt-databricks on SQL warehouse | See section 3 (dbt on Warehouse vs Lakehouse) |
| Serving | Power BI over SQL warehouse | Power BI **Direct Lake** semantic models over Lakehouse or Warehouse tables |
| CI/CD | Bundles + Git | Workspace Git integration + deployment pipelines, or the `fabric-cicd` library / Fabric CLI (verify) |

## 2. Ingestion design (Fabric)

Keep the framework's principles: config per feed, Bronze append-only and untyped, standard metadata columns, idempotent loads, one replay path.

```
Sources
  -> Mirroring (supported DBs) ........................ -> Bronze Lakehouse tables (mirrored, managed by Fabric)
  -> Pipeline Copy activity (SFTP, files, other DBs) -> Lakehouse Files/landing/<source>/<feed>/<yyyy>/<mm>/<dd>/
  -> Notebook extractor (REST APIs) .................. -> same landing path
Landing files
  -> Bronze notebook (reads new files, adds metadata) -> Bronze Delta tables (append)
```

**Config-driven feeds.** Reuse the existing `feeds/<source>/<feed>.yml` files and the pydantic config model. Change two things:
1. `extract.type` gains values that map to Fabric constructs: `mirror`, `copy_activity`, `notebook_api`, `external_drop`.
2. `landing` points at a OneLake path (`abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Files/...`) instead of a Unity Catalog Volume.

**One generic pipeline, many feeds.** Build a single parameterised pipeline: a Lookup reads the feed config (from a control table or the YAML committed to Git and published to a config table), a ForEach runs Copy or the notebook per feed, then calls the Bronze notebook. Adding a feed stays a config change.

**Bronze notebook.** Port `bronze/autoloader.py` to a function that:
- lists unseen files (compare against `ops.landed_files`, or use structured streaming with a checkpoint and `trigger(availableNow=True)`),
- reads them as strings with `_rescued_data`-style handling (`mode=PERMISSIVE`, a corrupt-record column, or an explicit rescue column you add),
- adds `_source_system`, `_feed`, `_file_path`, `_file_modified_at`, `_ingested_at`, `_batch_id`,
- appends to the Bronze Delta table.

Databricks Auto Loader's schema evolution and rescued-data behavior are not built in here. The notebook must implement schema-drift detection itself and alert on breaking changes (verify whether a native equivalent exists by the time of build).

**Mirroring caveats (verify).** Mirrored tables are replicas, not append-only history. If the Bronze "never fix, keep history" rule matters for a source, either snapshot mirrored tables into a Bronze history table on a schedule, or accept that Bronze for mirrored sources is a current-state copy and document the exception. Check the supported source list, any limits on table counts, and PII handling before relying on it.

**Operational tables.** `ops.ingest_watermarks` and `ops.ingest_runs` move to a small Lakehouse or Warehouse. The quality-gate functions in `quality/checks.py` are pure Python and carry over unchanged.

**Reuse vs rewrite from the current repo**

| Component | Fabric status |
|---|---|
| `config.py`, feed YAML schema | Reuse, extend `extract.type` and landing path |
| `quality/checks.py` | Reuse as is |
| `adapters/rest_api.py`, `adapters/sftp.py` | Reuse the Python (notebooks), or replace SFTP with the Data Factory connector |
| `adapters/jdbc.py` | Replace with mirroring or Copy activity. Keep as fallback |
| `bronze/autoloader.py` | Rewrite (section above) |
| `obs/state.py` | Port the Spark SQL to the Fabric ops store |
| `databricks.yml` | Replace with Git integration + deployment pipeline or `fabric-cicd` |

## 3. dbt design (Fabric)

There are two realistic engines. Pick one per project, since mixing them multiplies cost.

| | **A. dbt on Fabric Warehouse** (`dbt-fabric`) | **B. dbt on Lakehouse** (`dbt-fabricspark`, Livy) |
|---|---|---|
| Dialect | T-SQL | Spark SQL |
| Maturity | More established (verify) | Newer, fewer features (verify) |
| Incremental / merge | Supported via the adapter's strategies. Behavior differs from Databricks `merge` (verify) | Delta merge, closer to current models |
| Existing models | Need dialect porting | Mostly portable |
| Power BI | Direct Lake or DirectQuery on Warehouse | Direct Lake on Lakehouse tables |
| Security | T-SQL grants, RLS/CLS/dynamic masking in the Warehouse | OneLake security / SQL analytics endpoint (verify capabilities) |

**Recommendation:** Warehouse for Gold, because T-SQL security features (row-level security, column-level security, dynamic data masking) map directly to the privacy requirements. A reasonable split is Spark notebooks for Bronze and Silver heavy lifting (identity resolution on large data) and dbt on the Warehouse for Gold dims and facts. Decide after a one-week spike on the real SIS sample.

**Porting the current dbt project**

- `profiles.yml` changes to the Fabric adapter and auth (service principal via Entra ID).
- Replace Databricks-specific config (`liquid_clustering`, `tblproperties`, `file_format: delta`, column tags/masks) with adapter-supported equivalents. Table clustering does not carry over.
- Replace Spark SQL functions with T-SQL equivalents in Warehouse mode (`try_cast` -> `TRY_CAST`, `qualify` -> subquery with `ROW_NUMBER()`, `date_trunc` -> `DATETRUNC`/`DATEFROMPARTS`, string and array functions). Use dbt cross-database macros where possible.
- Contracts, tests, `unique`/`not_null`/`relationships`, seeds and the naming conventions carry over.
- Snapshots (SCD2 for students/staff): confirm adapter support, otherwise build SCD2 in an incremental model.
- PII tags stay as `meta` in YAML. Enforcement moves to Warehouse masking and Purview sensitivity labels (a post-hook or a separate script applies them).
- Source freshness: point `sources` at the Bronze Lakehouse tables through the SQL analytics endpoint. Note that endpoint metadata sync can lag, so build freshness checks with that in mind (verify).

**Alternative: no dbt.** Fabric notebooks plus Warehouse stored procedures can do the same transformations. This avoids adapter risk but loses lineage docs, tests, contracts and the contribution model the district can learn. Keep dbt unless the adapter proves unworkable in the spike. The job posting does not name dbt, so confirm acceptance either way.

## 4. Orchestration, CI/CD and operations

- **Orchestration:** Fabric Data Factory pipeline: ingest (Copy/mirror/notebook) -> Bronze notebook -> Silver (notebook or dbt) -> Gold (dbt) -> tests -> refresh semantic model. dbt runs through a Fabric notebook or Apache Airflow job item, or an external runner (Azure DevOps agent) that calls the Warehouse (verify the supported pattern).
- **Alerting:** pipeline failure activities posting to Teams/email, plus a quality-results table that a Power BI "data health" report reads.
- **Environments:** dev/test/prod workspaces, with deployment pipelines handling item promotion and deployment rules handling connection and parameter swaps.
- **Source control:** workspace Git integration for pipelines, notebooks, semantic models and reports. dbt project and Python library live in the same repo. Azure DevOps is likely, so check the district's existing setup.
- **Cost:** Fabric is capacity-based (CU), not per-cluster. Plan capacity sizing, smoothing/throttling monitoring, and pause schedules for non-prod capacities. Use the capacity metrics app.
- **Replay:** one guarded notebook/pipeline that reprocesses a landing path or date range, with an approval step for prod.

## 5. Security in Fabric

- Entra ID groups per role and district, assigned at workspace level (Admin/Member/Contributor/Viewer) and at item level. Keep workspace roles narrow, since workspace Contributor or higher can see underlying data.
- Prefer separate workspaces for Bronze/Silver (engineers only) and Gold/semantic (broader audiences).
- Row-level and column-level security in the Warehouse and in the semantic model. Use a single `security.user_scope` table and avoid per-report rules.
- Purview: scan the tenant, apply sensitivity labels to PII columns, and use lineage views for FERPA audits.
- Managed private endpoints, Key Vault for credentials, and workspace identity for trusted access. Audit via Purview and Fabric audit logs.
- Checkpoint: verify exactly which security features apply to which item type (Lakehouse vs Warehouse vs semantic model), since coverage differs and has been changing.

## 6. When to choose which

| Situation | Lean toward |
|---|---|
| Fabric capacity already purchased, Purview in use, team is Microsoft-centric | Fabric-native |
| Databricks contract exists and other district teams use it | Databricks, with Gold exposed to Power BI |
| Strong need for T-SQL RLS/CLS/masking at the data layer | Fabric Warehouse for Gold |
| Large-scale Spark transformation (identity matching over big data) | Spark in either platform |
| Smallest platform footprint for a temporary-role handoff | Fabric-native (one vendor, one admin surface) |

## 7. One-week spike to decide

1. Land one SIS file feed and one relational table (mirrored or Copy) into a Fabric Lakehouse.
2. Load Bronze with the metadata columns and a schema-drift check.
3. Run `stg_sis__student` and `dim_student` through `dbt-fabric` on a Warehouse and through `dbt-fabricspark` on the Lakehouse. Record porting effort, runtime, and any adapter gaps.
4. Build a Direct Lake semantic model with a row-level security role and test it with two users.
5. Write up capability gaps, estimated capacity cost, and a recommendation.

Exit criteria: all three of ingestion, transformation and secured serving work end to end on real (or realistic synthetic) data, with a clear list of what had to be rewritten.
