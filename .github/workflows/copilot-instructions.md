# Project context
Portfolio data engineering project: eBay listings pipeline. This is an EXISTING project being upgraded to production-style. DO NOT rewrite or restructure existing working code unless I explicitly ask.

## Existing (do not rebuild)
- Python ingestion from eBay API (retry, token refresh)
- Parquet on S3 partitioned by year/month/day
- Load into Snowflake Bronze
- dbt Silver and Gold (star schema)
- ~20 data-quality checks written to a results table
- dbt tests (Silver 10 pass / 3 warn, Gold 16 pass), run in dev only
- Airflow DAG (3 tasks, daily, retry 1, email on failure)
- EC2 + Docker, Power BI with scheduled refresh


## Rules
1. Read the existing code first. Propose a minimal diff, not a rewrite.
2. Work on ONE task at a time. List files to change before editing.
3. Every change must be idempotent: rerunning the same date must not duplicate data.
4. Never hard-code secrets. Use environment variables.
5. Use least-privilege roles for IAM and Snowflake.
6. Add or update tests for every change. Explain how to run them.
7. Keep names consistent with the existing repo (<naming convention>).
8. Ops tables go in schema `ops`: pipeline_runs, load_audit, dq_results, deployments, cost_daily.
9. Never run destructive SQL (DROP, TRUNCATE, DELETE) without showing it to me first.
10. After each task, update docs/DECISIONS.md with: decision, reason, trade-off.
11. If something is unclear, ask me before guessing.

## Stack
Python, Airflow, dbt-snowflake, Snowflake, AWS (S3, IAM, EC2), Docker, GitHub Actions.