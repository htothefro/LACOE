# Fabric Serving Layer (Hybrid Architecture)

Companion to [PLAN.md](PLAN.md). LACOE confirmed a hybrid design: Databricks does ingestion, transformation and ML, and Fabric/Power BI does reporting. This document covers the Fabric side only. It replaces the earlier Fabric-native ingestion and dbt variant, which is no longer planned (it remains in git history, commit `f1c37b0`, if the district later moves ETL to Fabric).

> Fabric changes quickly. Items marked (verify) must be checked against current Microsoft documentation before design sign-off.

## 1. Scope

| In scope for Fabric | Out of scope (stays in Databricks) |
|---|---|
| Access to Gold tables (shortcut or mirrored catalog) | Ingestion, Bronze, Silver, Gold transforms |
| Certified semantic models, measures, row-level security | dbt models and tests |
| Power BI reports, apps, workspaces | ML training and feature tables |
| Deployment pipelines and Git for Fabric items | Unity Catalog policies |
| Capacity, workspace roles, Purview integration | Source connectivity |

## 2. Getting Gold into Fabric

Three options. Choose in the week-one spike (section 7).

| Option | How it works | Pros | Cons / to verify |
|---|---|---|---|
| **OneLake shortcut** to the Delta tables in ADLS | Fabric Lakehouse holds shortcuts that point at Gold storage. No copy. | Simple, one copy, Direct Lake can read it. | Security is governed by the storage and shortcut credentials, not Unity Catalog policies. Row/column rules in Unity Catalog may not apply (verify). |
| **Mirrored Azure Databricks catalog** | Fabric mirrors Unity Catalog metadata and exposes tables. | Respects the catalog structure, less manual shortcut setup. | Check current feature status, supported table types, how Unity Catalog permissions are honored, and sync latency (verify). |
| **Copy Gold into Fabric** (pipeline) | Scheduled copy to a Lakehouse or Warehouse. | Fabric-side security (T-SQL RLS/CLS) fully under Fabric control. | A second copy of Gold, extra cost and drift risk. Use only if the first two cannot meet security or performance needs. |

Default preference: shortcut or mirrored catalog, no copy. Gold views that already apply row filtering are safer to expose than raw Gold tables, if the connection option supports views (verify).

## 3. Workspace design

- One Fabric workspace per environment (dev, test, prod), mapped to the matching Databricks catalog.
- Within an environment, separate workspaces when audiences differ: an engineering workspace (Lakehouse with shortcuts, model development) and a consumer workspace (certified semantic models, reports, apps).
- Name them to match the Databricks side, for example `lacoe-prod-gold-access`, `lacoe-prod-reports`.
- Capacity: size for semantic model refresh and concurrent report users. Put non-prod on a smaller capacity with a pause schedule.

## 4. Semantic models

- One certified model per domain: Student Success, Workforce/HR, Finance, Professional Development.
- Built on the Gold star schemas (PLAN.md section 4). The model mirrors the star: conformed dimensions shared across models where possible.
- Direct Lake on shortcut or mirrored tables where supported. Fall back to Import or DirectQuery if behavior is unsuitable (verify refresh and fallback behavior in the spike).
- All business measures (rates, counts, cost per student) are defined in the model, not in reports. Transformation logic stays in dbt.
- Model changes go through Git and deployment pipelines. A Gold schema change deploys to Databricks first, then the model updates in the same release.
- Row-level security roles read from the `security.user_scope` mapping (PLAN.md section 5). One role definition per model, tested with named test users.

## 5. Security in Fabric

- Entra ID groups per role and district, the same groups used in Databricks.
- Workspace roles: keep Admin/Member/Contributor to a few engineers, since those roles can see underlying data. Report authors and viewers get the narrowest role, with access through apps or item permissions.
- Row-level security in the semantic model. Where the data is also in a Warehouse, T-SQL RLS, column-level security and dynamic masking apply to the Warehouse path only.
- Purview: sensitivity labels on semantic models and reports, tenant scan, lineage view. Confirm lineage reaches back to Databricks tables.
- Fabric audit logs retained and reviewed alongside Unity Catalog audit logs.
- The access test suite in PLAN.md section 5 must cover the Power BI path, including a restricted user opening a report.

## 6. CI/CD and operations

- Workspace Git integration for semantic models and reports. Deployment pipelines (dev -> test -> prod) with deployment rules to swap connections per environment. `fabric-cicd` or the Fabric CLI can script promotion (verify).
- Refresh orchestration: the Databricks job that finishes Gold triggers the semantic model refresh (REST API call or Fabric pipeline trigger). Direct Lake models may need only a framing refresh (verify).
- Monitoring: capacity metrics app, refresh failures to Teams/email, a data-health report showing Gold freshness and the last model refresh.
- Cost: watch capacity utilization and throttling. Pause non-prod outside working hours.

## 7. One-week spike

1. Pick one Gold table (for example `dim_school` plus `fact_attendance_daily`).
2. Expose it to Fabric by shortcut, then by mirrored catalog. Record setup effort and sync behavior.
3. Build a Direct Lake semantic model with an RLS role.
4. Test with two users: confirm each sees only their own school, and that a user restricted in Unity Catalog cannot reach the same rows through Fabric.
5. Time a Gold update in Databricks to its appearance in a report (refresh lag).
6. Write up capability gaps and a recommendation for how Gold reaches Fabric.

Exit criteria: a secured report works end to end, the security rules hold on both sides, and the lag is acceptable to report users.

## 8. Open questions

- Is Fabric capacity already purchased, and at what size? Who administers the tenant?
- Does the district already have Power BI Premium workspaces or semantic models that must be kept?
- Who owns Purview, and is it already scanning Databricks?
- Do report authors sit in central IT or in the departments?
