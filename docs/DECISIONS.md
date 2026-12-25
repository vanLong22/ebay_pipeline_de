# Decisions

## Bronze file tracking and reruns

- **Decision:** Write one deterministic Parquet object per execution date, reload it into a temporary Snowflake table with `FORCE = TRUE`, then transactionally replace Bronze rows for that source file and upsert one load-audit record per Airflow run and file.
- **Reason:** A date rerun overwrites the same S3 key and replaces, rather than appends, its Bronze rows. `run_id`, `source_file`, `loaded_at`, and `rows_loaded` make each load traceable; failed loads are recorded and re-raised.
- **Trade-off:** The Airflow Snowflake role needs privileges to create temporary tables, load from the named stage, update Bronze rows, and write to `OPS.LOAD_AUDIT`. The stage must be rooted at the configured S3 base prefix. This is a targeted source-file replacement, not a general Bronze-table cleanup.

## Extract audit DDL and offline extractor tests

- **Decision:** Add the requested ops audit DDL separately from the Bronze load DDL, and test extractor response validation/retries using saved JSON and an in-memory S3 mock.
- **Reason:** The DDL remains limited to the requested new ops tables and `run_id` column; tests exercise API edge cases without network or cloud credentials.
- **Trade-off:** `(itemId, scraped_category_id)` is the extraction duplicate key so a listing observed in multiple categories remains valid. `ops.dq_results` must already exist before applying its `ALTER TABLE` statement.

## Silver observation grain and incremental processing

- **Decision:** Preserve one Silver observation per `(item_id, load_date)`. Incremental Silver models and the Gold listing fact use Snowflake `MERGE`; date-range runs reprocess a three-day lookback before `start_date`.
- **Reason:** This retains date-specific observations already stored in Bronze/S3, supports late-arriving rows, and makes rerunning a date/range idempotent.
- **Trade-off:** Existing dev Silver/Gold relations were built at older grains/schemas and need a one-time dev-only full refresh before normal scheduled runs. Full refresh remains supported because range predicates apply only when `is_incremental()` is true.

## Listing snapshot and disappearance handling

- **Decision:** Track `price_value`, `listing_status`, and `is_present` in the dbt check snapshot. Represent a listing missing from a current extract as a `NOT_OBSERVED` version with `is_present = false`; a later reappearance changes the flag and starts a new version. Do not replay snapshots for historical backfills.
- **Reason:** The project pins dbt 1.8, which does not support the newer `hard_deletes` snapshot configuration. A tombstone flag preserves a current state for each known listing while allowing reappearances to form a new version.
- **Trade-off:** An absent item means “not observed in this extract,” not confirmed ended; eBay search results are not a complete inventory. Snapshot history starts from the latest available Silver date and cannot be reconstructed for historical API states.

## Date-range backfill and environment targets

- **Decision:** Empty DAG date params resolve to the logical run date. An explicit range reloads existing S3 partitions and passes the range plus `run_id` to dbt; it does not call the eBay API. The DAG always targets `dev`; `profiles.yml` defaults to dev and provides prod only for explicit `--target prod`.
- **Reason:** eBay's API returns current state, so extracting it into an old partition would misrepresent historical data. Environment variables separate target database/schema configuration without embedding secrets.
- **Trade-off:** Backfills update Silver/Gold data but do not modify an existing SCD2 snapshot. The three-day lookback rereads extra dates and increases compute.

## Test gating and operational audit

- **Decision:** Run source freshness and S3/COPY-to-Bronze reconciliation before Silver; parse each dbt test's `target/run_results.json` and merge every result, including warnings, into `ops.dq_results` by `run_id` and test ID. Keep Gold and publish downstream of successful tests; run notify with `all_done`.
- **Reason:** Test failures become auditable and block dependent outputs, while warnings remain visible without silently failing the pipeline. Merge keys make task retries idempotent.
- **Trade-off:** `ops.dq_results` must have the additive columns in `jaffle_shop/macros/ops_audit.sql`. `publish` is a success gate/log only until an external destination is configured.

## Alerts

- **Decision:** Send Slack alerts for pipeline failures, source freshness breaches, and daily warehouse credits above 2. Disable cross-day Bronze row-count-drop alerts for incremental partitions because each daily partition contains a different category slice and is not comparable to the preceding date. Read the webhook and thresholds from environment variables, with `SLACK_WEBHOOK_URL` and `DAILY_CREDITS_THRESHOLD` names.
- **Reason:** The thresholds and Slack delivery were selected for Phase 3; freshness breaches reuse the source freshness results already persisted to `ops.dq_results`. Credit totals come from `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY` for the configured Snowflake warehouse.
- **Trade-off:** The Airflow Snowflake role needs access to `SNOWFLAKE.ACCOUNT_USAGE`; usage data can lag, so the daily credit total is the available total at notification time. An additive `ops.alert_deliveries` table deduplicates each alert type per run; once an attempt is recorded, a task retry will not resend it, even if Slack did not acknowledge the first attempt.

## CI/CD and cost tracking

- **Decision:** Use GitHub Actions to lint on pull requests, build changed dbt resources in a dedicated CI target with a base-branch manifest, and build prod only after merge to `main` behind the protected `production` environment. Record the deployed SHA in `ops.deployments`. Exclude invalid fixture seed/test from prod builds.
- **Reason:** CI and production use separate credentials, roles, databases/schemas, and GitHub environments; pull-request jobs never receive production secrets. The existing dbt project pins dbt 1.8, so generic-test YAML uses the compatible argument layout.
- **Trade-off:** dbt CI requires an internal PR and an isolated Snowflake CI schema/role; fork PRs receive lint only. Production deploy requires one-time `ops.deployments` setup and protected environment secrets/approval.

- **Decision:** Monitor `COMPUTE_WH` with a 70-credit monthly resource monitor notifying at 75% and 90%, set auto-suspend to 60 seconds, and merge daily warehouse metering into `ops.cost_daily`.
- **Reason:** The quota and warehouse were supplied for Phase 4. The scheduled task refreshes the last four completed UTC dates to account for `ACCOUNT_USAGE` latency.
- **Trade-off:** Applying the monitor replaces any monitor already assigned to `COMPUTE_WH`; auto-suspend changes behavior for all workloads on that warehouse. Snowflake account usage and task permissions must be configured manually, and the task's warehouse consumes credits too.

## Silver warning normalization

- **Decision:** Normalize discount percentages to the inclusive 0–100 range, canonicalize recognized adult-flag values to `TRUE`/`FALSE`, and floor negative seller feedback scores to zero in `stg_ebay_raw`.
- **Reason:** These were the three selected warning outcomes; the cleaned Silver model already applied equivalent transformations for these fields, so applying them in typed staging makes the tested Silver values consistent.
- **Trade-off:** Boundary clipping and flooring hide the anomalous value from Silver consumers, while Bronze retains the source record. Unrecognized adult-flag values remain unchanged and continue to be surfaced by the accepted-values warning. Snowflake execution is still required to confirm actual source rows pass.

## Browse API incremental extraction without Feed Beta access

- **Decision:** On normal daily runs, search all top-level categories for listings whose `itemStartDate` falls in the run date, and fully refresh one deterministic category slice per day. The default refresh cycle is seven days and can be changed with `EBAY_CATEGORY_REFRESH_DAYS`. The DAG runs a full reconciliation on day 1 of each month by default; `EBAY_FULL_RECONCILIATION_DAY_OF_MONTH` changes the day (1–28), and a manual Airflow run can set `full_reconciliation=true` to force a full scan.
- **Reason:** Feed Beta access is unavailable and the existing sequential full scan takes about 14 hours. Browse Search supports an item start-date filter, which captures newly listed items, while rotating full category scans refresh the known market over several daily runs.
- **Trade-off:** Browse Search does not provide a general changed-since filter. Existing listing price/status changes are observed when their category slice is refreshed, up to one refresh cycle later. Partial daily observations must not create `NOT_OBSERVED` tombstones; those are emitted only by a successful full reconciliation. A monthly full reconciliation can still take about 14 hours and fails if any category scan is incomplete.
