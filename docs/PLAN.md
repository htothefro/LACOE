# LACOE Enterprise Data Platform: Project Plan (v3)

Continues the earlier planning draft (`LACOE_Plans.txt`). Changes in this version: LACOE confirmed a **hybrid architecture** (Databricks for heavy ETL and ML, Fabric/Power BI for reporting). Section 1 records that decision and who owns what, section 5 adds two-platform security, and the delivery sequence now includes the Gold-to-Fabric connection.

## 1. Platform decision: hybrid (confirmed)

LACOE confirmed a hybrid architecture. The job posting describes Azure, Fabric, OneLake, Power BI, Purview and Entra ID, and the district also uses Databricks for heavy ETL and ML.

| Concern | Platform | Notes |
|---|---|---|
| Ingestion (files, DBs, APIs, SFTP) | Databricks | Existing `ingestion/` framework. Landing zone in ADLS. |
| Bronze, Silver, Gold transforms | Databricks | dbt-databricks, Unity Catalog, Delta. |
| ML (features, training, scoring) | Databricks | Scores are written back as Delta tables. Design when use cases are named. |
| Semantic models, Power BI, row-level security for reports | Fabric | Direct Lake or equivalent over Gold. |
| Classification, lineage, audit | Purview (spanning both) | Verify what Purview scans for Databricks. |
| Identity | Entra ID (spanning both) | Same groups in both platforms. |

```
Sources -> landing (ADLS) -> Databricks: Bronze -> Silver -> Gold (Delta, Unity Catalog)
                                                          |
                           OneLake shortcut or mirrored UC catalog (read, no copy)
                                                          |
                        Fabric: Direct Lake semantic models -> Power BI (RLS)
ML: Databricks reads Silver/Gold, writes features and scores back as Delta tables
```

**The handoff is Gold.** Fabric reads Gold from Databricks without copying it, through OneLake shortcuts or mirrored Unity Catalog (verify which is current, supported and performant for LACOE's setup). Fabric does no transformation. Avoid a second copy of Gold in Fabric, because the two would drift.

**Databricks workspace type:** classic workspace with serverless compute (SQL warehouses, jobs) enabled. Classic gives VNet, Private Link, own-storage and customer-managed-key control, which matters for student and HR data and now for storage shared with Fabric. Confirm with infosec before creating the workspace, since the type is hard to change. Check current Azure Databricks docs for the serverless-workspace option.

**What this means for the repo:** `ingestion/` and `lacoe_dbt/` are the main build. The Fabric-native ingestion and dbt design is no longer planned. The Fabric serving design is in [PLAN_FABRIC_SERVING.md](PLAN_FABRIC_SERVING.md).

**Still to confirm with LACOE:** which Databricks features are licensed and whether Unity Catalog is already in use, whether Gold reaches Fabric by shortcut, mirrored catalog or copy, and what the first ML use cases are.

## 2. Current state of the repo

- `ingestion/` is a config-driven framework (JDBC, SFTP, REST and external-drop adapters, Auto Loader writer, quality gates, watermarks). Unit tests only. **Never run against a workspace.**
- `lacoe_dbt/` has an SIS sample domain: staging, `int_student_xwalk`, `dim_student`, `dim_school`, `fact_enrollment`, `fact_attendance_daily`. Not run against a warehouse.
- All source tables, columns and connections are **placeholders** until discovery is done.
- Not built: PGP decryption, replay job, alert wiring, CI/CD, ERP/HR/PD domains, calendar dimension.

## 3. Target architecture

```
Sources (SIS, ERP, HR, PD/LMS, assessments)
  -> adapters / Data Factory / CDC
  -> landing zone (files, replayable)                          [Databricks side]
  -> Bronze (append-only, untyped, metadata columns)
  -> Silver: staging (typed, deduped) + intermediate (identity, conformance)
  -> Gold: star schemas (conformed dims + facts, contracts)
  ------------------------------------------------------------ platform boundary
  -> Fabric: shortcut / mirrored catalog -> certified semantic models -> Power BI (RLS)
```

Rules carried over from the original plan: one job per layer, Bronze is never fixed in place, one YAML per feed, idempotent loads, one guarded replay path.

Hybrid-specific rules:
- Gold is written only by Databricks. Fabric reads it and never writes back into it.
- Business logic and measures live in the Fabric semantic models. Transformation logic lives in dbt.
- Each Databricks environment catalog (dev/test/prod) maps to one Fabric workspace of the same environment.
- Everything Fabric reads is a Gold table with an enforced contract, so schema changes are caught in Databricks CI before they break reports.

## 4. Dimensional model

### 4.1 Conformed dimensions (build first)

| Dimension | Grain | Natural key | Notes |
|---|---|---|---|
| `dim_calendar` | one row per date | date | School year, term, instructional-day flag, fiscal year/period. Fiscal and school calendars are both needed, because ERP and SIS use different ones. |
| `dim_school` | one row per school (SCD2) | CDS code | District, county, type, grade span, charter flag. |
| `dim_district` | one row per district | CDS district code | LACOE serves many districts. District is the main security boundary. |
| `dim_student` | one row per student (SCD2) | SSID, bridged to local SIS ID | PII columns tagged. Demographics shown as attributes or a junk dimension. |
| `dim_staff` | one row per employee (SCD2) | employee ID | Bridges HR, ERP payroll and PD. Role, job class, site, FTE. |
| `dim_course` | one row per course section | course code and section | A2G flags, subject, credit. |
| `dim_funding_source` | one row per fund/resource | fund + resource | Needed for ERP and for program cost allocation. |
| `dim_program` | one row per program | program code | Special ed, EL, foster, and similar. Use only if the questions call for it. |

Use surrogate keys for all joins. Keep the natural keys as columns. Late-arriving dimension rows get an "unknown" member, not a dropped fact.

### 4.2 Facts by domain

Declare the grain in the model description and enforce it with a uniqueness test.

**Student**
- `fact_enrollment`: one row per student, school, enrollment span. Used for membership counts.
- `fact_attendance_daily`: one row per student, school, date. Status via a reference code.
- `fact_assessment_result`: one row per student, assessment, administration, subscore. Include both scale score and performance level.
- `fact_grade`: one row per student, course section, marking period.
- `fact_discipline_incident`: one row per student per incident. Check the district's policy on exposing this.

**ERP / Finance**
- `fact_gl_transaction`: one row per GL journal line. Dims: date, fund/resource, object/account, school or site, program. The detail-level fact.
- `fact_budget`: one row per account-period budget version. Keep the version so budget vs actual vs revised works.
- `fact_payroll`: one row per employee, pay period, earnings code.
- `fact_position`: periodic snapshot of position control (authorized vs filled FTE).
- `fact_purchase_order` / `fact_ap_invoice`: add only when a question needs them.

**HR / Workforce**
- `fact_staff_assignment`: one row per employee, assignment, effective span. Use a factless/accumulating style.
- `fact_staff_headcount_snapshot`: monthly snapshot, for turnover and vacancy.

**Professional Development**
- `fact_pd_participation`: one row per staff member, session, registration status.
- `fact_pd_cost`: one row per session or contract, linked to GL through fund/resource. This is what answers "PD spend vs outcomes".
- Staff-to-student links go through `dim_staff` assignment to school and course, never through a direct join.

### 4.3 Cross-domain questions the model must support

Collect the real list from stakeholders in discovery. Drafts to test the design against:
1. Cost per student by school (`fact_gl_transaction` + `fact_enrollment`).
2. PD spend per school against attendance and assessment trends (`fact_pd_cost` + `dim_school` + student facts).
3. Staffing ratios and vacancy by school (`fact_position` + `fact_enrollment`).
4. Spend by funding source against student program participation.

Only conformed dimensions join facts together. If a question needs a join between two facts, route it through shared dims or build a separate cross-process mart.

### 4.4 Identity resolution

- Student: SSID is the target key. Many local systems carry only the district ID. Build `int_student_xwalk` with source, source ID, SSID, match method, confidence and effective dates. Unmatched records stay visible in a review queue and are never silently dropped.
- Staff: employee ID from HR is the master. ERP payroll, PD/LMS and email addresses map into `int_staff_xwalk`. PD systems often use only email, so expect fuzzy matching and a manual-review process.
- School: CDS code is the master. Add a crosswalk from each system's local site code.
- Required tests: crosswalk uniqueness, match-rate thresholds per source, orphan counts, and a reconciliation report that a data steward reviews each load.

## 5. Security and privacy

The posting puts significant weight on RBAC/ABAC, Entra ID, Purview classification and audit. Plan for it from day one.

- **Classification:** tag every column (PII, FERPA, financial, HR-confidential) in dbt YAML. Sync the tags to Purview or Unity Catalog.
- **Identity:** Entra ID groups per role and per district. Service principals for pipelines. Secrets in Key Vault only.
- **Row-level access:** district and school scope applied in the semantic model and, where supported, in the platform. The rule must be a single mapping table (`security.user_scope`), not logic scattered across reports.
- **Column-level access:** hash or mask direct identifiers in Silver. Gold exposes only what the semantic models need. Names and contact details are not in Gold unless a use case requires them.
- **Separation:** HR/payroll data is more sensitive than student data. Use separate schemas and groups, and do not let a student-data role reach salary data by default.
- **Audit:** enable access logging. Keep a record of who was granted what and when.
- **Agreements:** FERPA, SOPIPA, AB 1584 and vendor data-sharing agreements. Start these in week 1, since they block sources, not code.

### Two-platform security (hybrid)

Access is now enforced in two places, and a gap between them is the main security risk.

- **One source of truth for scope.** A single `security.user_scope` mapping (user or group -> district, school, data domain) feeds both Unity Catalog policies and Fabric/Power BI row-level security. Do not maintain two copies by hand.
- **Shortcuts can bypass rules.** Data read through a OneLake shortcut or mirrored catalog may be governed by the source or by the consuming side depending on configuration (verify). Test explicitly that a user restricted in Unity Catalog cannot see the same rows through Fabric, and the reverse.
- **Minimize what crosses the boundary.** Only Gold tables are exposed to Fabric. Bronze, Silver and ML feature tables stay in Databricks. PII columns excluded from Gold never reach Fabric.
- **Same identities.** Entra ID groups drive both platforms. Service principals or managed identities for the Databricks-to-Fabric connection get read-only access to Gold and nothing else.
- **Workspace roles.** In Fabric, Contributor and above can see underlying data. Keep those roles to a few engineers, and give report authors and viewers the narrowest role.
- **ML outputs** are classified like their inputs. Scores about students are student data.
- **Audit across both.** Unity Catalog audit logs, Fabric audit logs and Purview should answer "who accessed this student's data" in one place. Confirm what Purview can scan for Databricks.
- **Test the whole path.** Add an access test suite: for each role, a set of queries in Databricks and a report in Power BI with expected row and column visibility. Run it in CI before promotion.

## 6. Delivery sequence

### First 30 days: discovery and decisions
- Confirm the open hybrid questions in section 1 (licensing, how Gold reaches Fabric, first ML use cases) and get infosec's decision on the Databricks workspace type.
- Build the source catalog: owner, vendor, access method, volume, cadence, change tracking, PII.
- Meet source SMEs for ERP, SIS, HR and PD. Get sample extracts of each.
- Gather 5-10 stakeholder questions and rank them.
- Get the governance and security matrix drafted with infosec and data governance.
- Pick the first domain. Recommended: student (enrollment and attendance) plus school, since the sample code exists and student data has the clearest keys.

### Days 30-60: platform and first pipeline
- Dev/test/prod environments on both platforms (Databricks catalogs, Fabric workspaces), storage, Entra ID groups, Git and CI/CD. Infrastructure as code if the district allows it.
- **Spike (one week):** one Gold table through to a secured Power BI report. Test the shortcut or mirrored-catalog connection, Direct Lake behavior, metadata refresh lag, and that row-level restrictions hold on both sides.
- Replace placeholder feeds with the real first source. Run the framework end to end in dev.
- Wire alerting (email or Teams) and a runbook.
- Build `dim_calendar`, `dim_school`, `dim_district` and the student crosswalk.

### Days 60-90: first Gold and first report
- `dim_student`, `fact_enrollment`, `fact_attendance_daily` with contracts and tests.
- Row-count reconciliation against the source system.
- Gold exposed to Fabric using the approach chosen in the spike.
- First certified semantic model with RLS. First two dashboards, reviewed by a real user.
- Two-platform access test suite passing in CI.
- Publish a data dictionary.

### After 90 days: repeat per domain
HR/staff, then ERP, then PD, then assessments. ML work starts once a use case, its data and its owner are named. Each domain brings its own business question, source catalog entry, crosswalk work, star schema and certified model.

## 7. Quality and operations
- Per feed: freshness, minimum rows, row-drop vs prior load, rescued-data rate.
- Per model: unique, not_null, relationships, accepted values, contracts on Gold.
- Reconciliation to source totals for enrollment, GL totals by fund and period, and payroll totals by pay period.
- One guarded backfill path. Never ad hoc reruns against prod.
- Cost controls on both bills: Databricks (auto-stop, job sizing, DBU tags per workload) and Fabric capacity (utilization monitoring, throttling alerts, pause schedules for non-prod).
- Cross-platform monitoring: a Gold-table freshness check that also confirms the Fabric semantic model refreshed after it. Alerts go to one channel.
- Promotion: a Gold schema change deploys on the Databricks side first, then the Fabric model updates in the same release.
- Handoff: contribution guide and onboarding docs, so district staff can add feeds without the original builder. The role appears temporary, so this is a deliverable, not a nice-to-have.

## 8. Risks
1. **Two-platform security gaps** between Unity Catalog and Fabric (section 5).
2. **Identity matching** across SIS, HR, ERP and PD.
3. **Agreements and approvals** (FERPA, vendors, infosec) blocking sources.
4. **Source access.** Vendor-hosted systems may offer only nightly exports.
5. **Scope.** "Blend everything" must become a sequence of domains with one question each.
6. **Continuity.** The role is posted as full-time temporary, so documentation and conventions must carry the project.
7. **Untested code.** The scaffold has not run against a workspace.
8. **Boundary behavior.** Shortcut or mirroring performance, metadata lag and feature limits are unverified until the spike.
9. **Operating two platforms** with different billing, admin surfaces and skills, handed to a team after a temporary role ends.

## 9. Open questions to ask in week 1
- Which role in the posting is this (architect, platform, security, data engineer)? Who covers the other three?
- Which Databricks features are licensed, and is Unity Catalog already in use? Is Fabric capacity purchased? Which region and tenant?
- How should Gold reach Fabric: OneLake shortcuts, mirrored catalog, or a copy? Who approves the choice?
- What are the first ML use cases, who owns them, and what data do they need?
- What does infosec require for the Databricks workspace (classic vs serverless, Private Link, customer-managed keys)?
- Which ERP, SIS, HR and PD/LMS systems are in scope, and what can each export?
- Who owns data governance, and is there an existing classification policy?
- Is there an existing Azure DevOps or GitHub organisation? (The repo currently sits in a personal GitHub account and should move to the district's or employer's before real work starts.)
- Which districts and schools are in scope for the first release?
- What is the contract end date, and which deliverables matter most before it?
