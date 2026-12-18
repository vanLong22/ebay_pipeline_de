# Upgrade plan

## Phase 1 – Ops foundation
- [ ] Create schema ops + tables pipeline_runs, load_audit, dq_results (add run_id)
- [ ] Idempotent S3 write (fixed path per date, overwrite)
- [ ] Bronze load with COPY INTO + file tracking (run_id, source_file, loaded_at)
- [ ] Silver MERGE on business key
- [ ] Move secrets out of code; tighten IAM/Snowflake roles
- [ ] Turn on daily schedule (start 3–4 week evidence window)

## Phase 2 – Data reliability
- [x] dbt incremental models
- [x] Backfill via date parameters in DAG (reload from S3; no historical API extraction)
- [x] SCD2 via dbt snapshot (price, listing status)
- [x] Separate dev/prod targets (dev default)
- [x] Run dbt tests inside DAG; block Gold when Silver tests fail and publish when Gold tests fail
- [x] Resolve 3 Silver warnings in Silver staging (warehouse verification pending)
- [x] Source freshness + tests proving invalid sample rows are rejected
- [x] Split Airflow into tasks: extract, load, source_check, dbt_run_silver, dbt_test_silver, dbt_snapshot, dbt_run_gold, dbt_test_gold, publish, notify

## Phase 3 – Observability
- [x] Alerts (Slack): pipeline failure, data quality, cost (warehouse verification pending)
- [x] Row-count anomaly check vs previous day (25% drop threshold; warehouse verification pending)
- [ ] Power BI "Pipeline Health" page from ops tables
- [ ] Verify Power BI refresh runs after pipeline

## Phase 4 – Delivery, cost, performance
- [x] GitHub Actions workflow: lint + changed-model dbt build on PR; prod build/deploy on merge (manual setup pending)
- [x] ops.deployments commit-SHA recording added (Snowflake DDL/setup pending)
- [x] Cost-control SQL and daily metering task written (Snowflake setup/privileges pending)
- [ ] Performance before/after measurements
- [ ] (Optional) Terraform

## Phase 5 – Docs
- [ ] Architecture diagram, dbt docs (descriptions), lineage, runbook
- [ ] 2–3 post-mortems from real incidents
- [ ] README: Use case section + Production-style section