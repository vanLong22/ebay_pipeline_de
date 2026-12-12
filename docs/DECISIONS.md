# Decisions

## Bronze file tracking and reruns

- **Decision:** Write one deterministic Parquet object per execution date, reload it into a temporary Snowflake table with `FORCE = TRUE`, then transactionally replace Bronze rows for that source file and upsert one load-audit record per Airflow run and file.
- **Reason:** A date rerun overwrites the same S3 key and replaces, rather than appends, its Bronze rows. `run_id`, `source_file`, `loaded_at`, and `rows_loaded` make each load traceable; failed loads are recorded and re-raised.
- **Trade-off:** The Airflow Snowflake role needs privileges to create temporary tables, load from the named stage, update Bronze rows, and write to `OPS.LOAD_AUDIT`. The stage must be rooted at the configured S3 base prefix. This is a targeted source-file replacement, not a general Bronze-table cleanup.

## Extract audit DDL and offline extractor tests

- **Decision:** Add the requested ops audit DDL separately from the Bronze load DDL, and test extractor response validation/retries using saved JSON and an in-memory S3 mock.
- **Reason:** The DDL remains limited to the requested new ops tables and `run_id` column; tests exercise API edge cases without network or cloud credentials.
- **Trade-off:** `(itemId, scraped_category_id)` is the extraction duplicate key so a listing observed in multiple categories remains valid. `ops.dq_results` must already exist before applying its `ALTER TABLE` statement.
