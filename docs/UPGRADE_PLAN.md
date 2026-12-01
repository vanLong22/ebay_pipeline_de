# Upgrade plan

## Phase 1 – Ops foundation
- [ ] Create schema ops + tables pipeline_runs, load_audit, dq_results (add run_id)
- [ ] Idempotent S3 write (fixed path per date, overwrite)
- [ ] Bronze load with COPY INTO + file tracking (run_id, source_file, loaded_at)
- [ ] Silver MERGE on business key
- [ ] Move secrets out of code; tighten IAM/Snowflake roles
- [ ] Turn on daily schedule (start 3–4 week evidence window)

## Phase 2 – Data reliability
- [ ] dbt incremental models
- [ ] Backfill via date parameter in DAG
- [ ] SCD2 via dbt snapshot (price, status of listings)
- [ ] Separate dev/prod targets
- [ ] Run dbt test inside DAG; block Gold when error-level tests fail
- [ ] Resolve 3 Silver warnings (fix or document acceptance)
- [ ] source freshness + test proving bad records are rejected
- [ ] Split Airflow into tasks: extract, load, source_check, dbt_run, dbt_test, publish, notify

## Phase 3 – Observability
- [ ] Alerts (Slack/Telegram): pipeline failure, data quality, cost
- [ ] Row-count anomaly check vs previous days
- [ ] Power BI "Pipeline Health" page from ops tables
- [ ] Verify Power BI refresh runs after pipeline

## Phase 4 – Delivery, cost, performance
- [ ] GitHub Actions: lint + dbt build (modified models) on PR; deploy on merge
- [ ] ops.deployments records commit SHA
- [ ] Snowflake resource monitor + auto-suspend + ops.cost_daily
- [ ] Performance before/after measurements
- [ ] (Optional) Terraform

## Phase 5 – Docs
- [ ] Architecture diagram, dbt docs (descriptions), lineage, runbook
- [ ] 2–3 post-mortems from real incidents
- [ ] README: Use case section + Production-style section