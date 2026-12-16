from datetime import date, datetime, timedelta
import json
import logging
import os
import re
import subprocess
import sys

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger("AirflowDAG.EbayPipeline")

DAG_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_DIR = os.path.abspath(os.path.join(DAG_DIR, ".."))
DBT_PROJECT_DIR = os.path.join(REPO_DIR, "jaffle_shop")
DBT_PROFILES_DIR = DBT_PROJECT_DIR

sys.path.append(REPO_DIR)
from include.ebay_ingest import scrape_all_ebay_categories, upload_parquet_partitioned_to_s3

DBT_TARGET = "dev"
LOOKBACK_DAYS = 3
DBT_SELECTOR_SILVER = [
    "source:raw_ebay_bronze",
    "stg_ebay_raw",
    "ebay_data_cleaned",
    "tag:silver_fixture",
    "tag:silver_test",
]
DBT_SELECTOR_GOLD = ["marts"]

default_args = {
    "owner": "ebay_data_engineer",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["longle18704@gmail.com"],
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _run_window(kwargs):
    params = kwargs.get("params") or {}
    raw_start = params.get("start_date") or ""
    raw_end = params.get("end_date") or ""
    logical_date = date.fromisoformat(kwargs["ds"])
    start_date = date.fromisoformat(raw_start) if raw_start else logical_date
    end_date = date.fromisoformat(raw_end) if raw_end else logical_date
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date.")

    dag_run = kwargs.get("dag_run")
    is_manual_historical = (
        dag_run is not None
        and str(dag_run.run_type).lower().endswith("manual")
        and logical_date < datetime.now().date()
    )
    is_backfill = bool(raw_start or raw_end) or is_manual_historical
    return start_date, end_date, is_backfill


def _date_range(start_date, end_date):
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def _vars_json(kwargs):
    start_date, end_date, _ = _run_window(kwargs)
    return json.dumps(
        {
            "run_id": kwargs["run_id"],
            "run_date": kwargs["ds"],
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "lookback_days": LOOKBACK_DAYS,
        }
    )


def _record_pipeline_start(run_id, run_date):
    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(
            """
            MERGE INTO EBAY_DB.OPS.PIPELINE_RUNS AS target
            USING (
                SELECT %s AS RUN_ID, 'ebay_end_to_end_pipeline' AS DAG_ID,
                       %s::DATE AS RUN_DATE
            ) AS source
            ON target.RUN_ID = source.RUN_ID
            WHEN MATCHED THEN UPDATE SET
                DAG_ID = source.DAG_ID,
                RUN_DATE = source.RUN_DATE,
                START_TIME = CURRENT_TIMESTAMP(),
                END_TIME = NULL,
                STATUS = 'RUNNING',
                ROWS_EXTRACTED = 0,
                ROWS_LOADED = 0
            WHEN NOT MATCHED THEN INSERT
                (RUN_ID, DAG_ID, RUN_DATE, START_TIME, STATUS)
            VALUES
                (source.RUN_ID, source.DAG_ID, source.RUN_DATE,
                 CURRENT_TIMESTAMP(), 'RUNNING')
            """,
            (run_id, run_date),
        )
        connection.commit()
    finally:
        cursor.close()
        connection.close()


def _update_run_counts(run_id, rows_extracted=None, rows_loaded=None):
    assignments = []
    values = []
    if rows_extracted is not None:
        assignments.append("ROWS_EXTRACTED = %s")
        values.append(rows_extracted)
    if rows_loaded is not None:
        assignments.append("ROWS_LOADED = %s")
        values.append(rows_loaded)
    if not assignments:
        return

    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(
            "UPDATE EBAY_DB.OPS.PIPELINE_RUNS SET "
            + ", ".join(assignments)
            + " WHERE RUN_ID = %s",
            tuple(values + [run_id]),
        )
        connection.commit()
    finally:
        cursor.close()
        connection.close()


def run_ebay_pipeline(**kwargs):
    run_id = kwargs["run_id"]
    _record_pipeline_start(run_id, kwargs["ds"])
    start_date, end_date, is_backfill = _run_window(kwargs)
    if is_backfill:
        logger.info(
            "Historical/backfill run %s-%s: skipping eBay extraction; "
            "Bronze will be reloaded from existing S3 partitions.",
            start_date,
            end_date,
        )
        return None

    execution_date = date.fromisoformat(kwargs["ds"])
    raw_data = scrape_all_ebay_categories()
    source_file = upload_parquet_partitioned_to_s3(
        raw_data,
        target_date=datetime.combine(execution_date, datetime.min.time()),
    )
    if not source_file:
        raise RuntimeError("Extractor did not return the uploaded S3 source file.")
    _update_run_counts(run_id, rows_extracted=len(raw_data))
    logger.info(
        "Extracted %s rows for %s into %s",
        len(raw_data),
        execution_date,
        source_file,
    )
    return source_file
 

def load_bronze_and_audit(**kwargs):
    run_id = kwargs["run_id"]
    start_date, end_date, is_backfill = _run_window(kwargs)
    source_file = kwargs["ti"].xcom_pull(
        task_ids="extract",
        key="return_value",
    )
    if not is_backfill and not source_file:
        raise RuntimeError("Extract did not provide an S3 source file.")

    files = (
        [
            "year={}/month={}/day={}/ebay_raw_data.parquet".format(
                d.strftime("%Y"), d.strftime("%m"), d.strftime("%d")
            )
            for d in _date_range(start_date, end_date)
        ]
        if is_backfill
        else [source_file]
    )
    if not files:
        raise RuntimeError("No S3 files were selected for the requested date range.")

    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    connection = hook.get_conn()
    cursor = connection.cursor()
    total_rows_loaded = 0
    transaction_started = False
    load_committed = False
    try:
        cursor.execute(
            """
            CREATE TEMPORARY TABLE EBAY_DB.BRONZE.TMP_EBAY_LOAD (
                RAW_DATA VARIANT,
                SOURCE_FILE VARCHAR
            )
            """
        )
        copy_results = []
        for offset in range(0, len(files), 1000):
            batch = files[offset : offset + 1000]
            files_sql = ", ".join("'" + file.replace("'", "''") + "'" for file in batch)
            cursor.execute(
                f"""
                COPY INTO EBAY_DB.BRONZE.TMP_EBAY_LOAD (RAW_DATA, SOURCE_FILE)
                FROM (
                    SELECT $1, METADATA$FILENAME
                    FROM @EBAY_DB.BRONZE.EBAY_S3_STAGE/
                )
                FILES = ({files_sql})
                FILE_FORMAT = (
                    FORMAT_NAME = EBAY_DB.BRONZE.EBAY_RAW_PARQUET_FORMAT
                )
                FORCE = TRUE
                ON_ERROR = 'ABORT_STATEMENT'
                """
            )
            copy_results.extend(cursor.fetchall())

        if not copy_results:
            raise RuntimeError(
                "COPY INTO found no S3 files for the requested date range."
            )

        connection.autocommit(False)
        cursor.execute("BEGIN")
        transaction_started = True
        cursor.execute(
            """
            DELETE FROM EBAY_DB.BRONZE.RAW_EBAY_LISTINGS
            WHERE SOURCE_FILE IN (
                SELECT DISTINCT SOURCE_FILE FROM EBAY_DB.BRONZE.TMP_EBAY_LOAD
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO EBAY_DB.BRONZE.RAW_EBAY_LISTINGS
                (RAW_DATA, SRC_FILE_NAME, RUN_ID, SOURCE_FILE, LOADED_AT,
                 LOAD_TIMESTAMP)
            SELECT
                RAW_DATA,
                SOURCE_FILE,
                %s,
                SOURCE_FILE,
                CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
                CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
            FROM EBAY_DB.BRONZE.TMP_EBAY_LOAD
            """,
            (run_id,),
        )
        for result in copy_results:
            source_file_name = result[0]
            rows_loaded = int(result[3] or 0)
            total_rows_loaded += rows_loaded
            cursor.execute(
                """
                MERGE INTO EBAY_DB.OPS.LOAD_AUDIT AS target
                USING (
                    SELECT %s AS RUN_ID, %s AS SOURCE_FILE, %s AS ROWS_LOADED,
                           'SUCCESS' AS STATUS,
                           CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS LOADED_AT
                ) AS source
                ON target.RUN_ID = source.RUN_ID
                   AND target.SOURCE_FILE = source.SOURCE_FILE
                WHEN MATCHED THEN UPDATE SET
                    ROWS_LOADED = source.ROWS_LOADED,
                    STATUS = source.STATUS,
                    LOADED_AT = source.LOADED_AT
                WHEN NOT MATCHED THEN INSERT
                    (RUN_ID, SOURCE_FILE, ROWS_LOADED, STATUS, LOADED_AT)
                VALUES
                    (source.RUN_ID, source.SOURCE_FILE, source.ROWS_LOADED,
                     source.STATUS, source.LOADED_AT)
                """,
                (run_id, source_file_name, rows_loaded),
            )
        connection.commit()
        transaction_started = False
        load_committed = True
        _update_run_counts(run_id, rows_loaded=total_rows_loaded)
        logger.info(
            "Bronze load completed: run_id=%s rows_loaded=%s files=%s",
            run_id,
            total_rows_loaded,
            len(copy_results),
        )
        return total_rows_loaded
    except Exception:
        if transaction_started:
            connection.rollback()
        if not load_committed:
            for result in (copy_results if "copy_results" in locals() else []):
                cursor.execute(
                    """
                    MERGE INTO EBAY_DB.OPS.LOAD_AUDIT AS target
                    USING (
                        SELECT %s AS RUN_ID, %s AS SOURCE_FILE, %s AS ROWS_LOADED,
                               'FAILED' AS STATUS,
                               CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS LOADED_AT
                    ) AS source
                    ON target.RUN_ID = source.RUN_ID
                       AND target.SOURCE_FILE = source.SOURCE_FILE
                    WHEN MATCHED THEN UPDATE SET
                        ROWS_LOADED = source.ROWS_LOADED,
                        STATUS = source.STATUS,
                        LOADED_AT = source.LOADED_AT
                    WHEN NOT MATCHED THEN INSERT
                        (RUN_ID, SOURCE_FILE, ROWS_LOADED, STATUS, LOADED_AT)
                    VALUES
                        (source.RUN_ID, source.SOURCE_FILE, source.ROWS_LOADED,
                         source.STATUS, source.LOADED_AT)
                    """,
                    (run_id, result[0], int(result[3] or 0)),
                )
            connection.commit()
        raise
    finally:
        cursor.close()
        connection.close()


def _dbt_target_path(task_id, kwargs):
    target_path = os.path.join(DBT_PROJECT_DIR, "target")
    os.makedirs(target_path, exist_ok=True)
    return target_path


def _dbt_command(args, kwargs, target_path=None):
    command = [
        "dbt",
        *args,
        "--project-dir",
        DBT_PROJECT_DIR,
        "--profiles-dir",
        DBT_PROFILES_DIR,
        "--target",
        DBT_TARGET,
    ]
    if target_path:
        command.extend(["--target-path", target_path])
    logger.info("Running dbt command: %s", command)
    return subprocess.run(command, cwd=DBT_PROJECT_DIR, check=False)


def source_check(**kwargs):
    vars_json = _vars_json(kwargs)
    target_path = _dbt_target_path("source_check", kwargs)
    deps_result = _dbt_command(["deps"], kwargs)
    if deps_result.returncode:
        raise RuntimeError("dbt deps failed with exit code {}.".format(deps_result.returncode))

    sources_path = os.path.join(target_path, "sources.json")
    if os.path.exists(sources_path):
        os.remove(sources_path)
    freshness_result = _dbt_command(
        [
            "source",
            "freshness",
            "--select",
            "source:raw_ebay_bronze.raw_ebay_listings",
            "--vars",
            vars_json,
        ],
        kwargs,
        target_path=target_path,
    )
    source_results = []
    if os.path.isfile(sources_path):
        with open(sources_path, "r", encoding="utf-8") as sources_file:
            source_results = json.load(sources_file).get("results", [])
    freshness_rows = [
        {
            "test_name": "source_freshness:{}".format(
                source_result.get("unique_id", "unknown")
            ),
            "status": str(source_result.get("status", "unknown")).lower(),
            "failures": 1
            if str(source_result.get("status", "")).lower() in {"warn", "error"}
            else 0,
            "message": json.dumps(source_result, default=str),
        }
        for source_result in source_results
    ]
    if not freshness_rows:
        freshness_rows = [
            {
                "test_name": "source_freshness:raw_ebay_bronze.raw_ebay_listings",
                "status": "fail",
                "failures": 1,
                "message": "dbt produced no source freshness results or sources.json; "
                "exit code {}".format(
                    freshness_result.returncode,
                ),
            }
        ]
    persist_dq_results(kwargs["run_id"], freshness_rows)

    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(
            """
            SELECT audit.SOURCE_FILE,
                   MAX(audit.ROWS_LOADED) AS S3_ROWS,
                   COUNT(bronze.SOURCE_FILE) AS BRONZE_ROWS
            FROM EBAY_DB.OPS.LOAD_AUDIT AS audit
            LEFT JOIN EBAY_DB.BRONZE.RAW_EBAY_LISTINGS AS bronze
              ON bronze.SOURCE_FILE = audit.SOURCE_FILE
            WHERE audit.RUN_ID = %s
            GROUP BY audit.SOURCE_FILE
            """,
            (kwargs["run_id"],),
        )
        reconciliations = cursor.fetchall()
    finally:
        cursor.close()
        connection.close()

    if not reconciliations:
        raise RuntimeError("No load_audit rows found for this run; reconciliation cannot pass.")

    mismatch = False
    results = []
    for source_file, s3_rows, bronze_rows in reconciliations:
        passed = int(s3_rows) == int(bronze_rows)
        mismatch = mismatch or not passed
        results.append(
            {
                "test_name": "source_reconciliation:{}".format(source_file),
                "status": "pass" if passed else "fail",
                "failures": 0 if passed else abs(int(s3_rows) - int(bronze_rows)),
                "message": "S3/COPY rows={}, Bronze rows={}".format(
                    s3_rows, bronze_rows
                ),
            }
        )
    persist_dq_results(kwargs["run_id"], results)
    if freshness_result.returncode or any(
        result["status"] in {"error", "fail"} for result in freshness_rows
    ):
        raise RuntimeError("dbt source freshness failed.")
    if mismatch:
        raise RuntimeError("S3/COPY-to-Bronze row-count reconciliation failed.")


def persist_dq_results(run_id, results):
    if not results:
        return
    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    try:
        for result in results:
            cursor.execute(
                """
                MERGE INTO EBAY_DB.OPS.DQ_RESULTS AS target
                USING (
                    SELECT %s AS RUN_ID, %s AS TEST_NAME, %s AS STATUS,
                           %s AS FAILURES, %s AS MESSAGE,
                           CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS EXECUTED_AT
                ) AS source
                ON target.RUN_ID = source.RUN_ID
                   AND target.TEST_NAME = source.TEST_NAME
                WHEN MATCHED THEN UPDATE SET
                    STATUS = source.STATUS,
                    FAILURES = source.FAILURES,
                    MESSAGE = source.MESSAGE,
                    EXECUTED_AT = source.EXECUTED_AT
                WHEN NOT MATCHED THEN INSERT
                    (RUN_ID, TEST_NAME, STATUS, FAILURES, MESSAGE, EXECUTED_AT)
                VALUES
                    (source.RUN_ID, source.TEST_NAME, source.STATUS,
                     source.FAILURES, source.MESSAGE, source.EXECUTED_AT)
                """,
                (
                    run_id,
                    result["test_name"],
                    result["status"],
                    result["failures"],
                    result["message"],
                ),
            )
        connection.commit()
    finally:
        cursor.close()
        connection.close()


def run_dbt_silver(**kwargs):
    vars_json = _vars_json(kwargs)
    result = _dbt_command(
        ["run", "--select", "ebay_data_cleaned", "ebay_data_json_expanded",
         "--vars", vars_json],
        kwargs,
    )
    if result.returncode:
        raise RuntimeError("dbt Silver run failed with exit code {}.".format(result.returncode))


def run_dbt_test(task_id, selectors, kwargs):
    if task_id == "dbt_test_silver":
        seed_result = _dbt_command(
            ["seed", "--select", "invalid_listing_rows"],
            kwargs,
        )
        if seed_result.returncode:
            raise RuntimeError("dbt seed for invalid-row fixtures failed.")

    _run_and_persist_dbt_tests(task_id, selectors, kwargs)


def _run_and_persist_dbt_tests(task_id, selectors, kwargs):
    target_path = _dbt_target_path(task_id, kwargs)
    run_results_path = os.path.join(target_path, "run_results.json")
    if os.path.exists(run_results_path):
        os.remove(run_results_path)
    result = _dbt_command(
        ["test", "--select", *selectors, "--vars", _vars_json(kwargs)],
        kwargs,
        target_path=target_path,
    )
    if not os.path.isfile(run_results_path):
        raise RuntimeError(
            "dbt test did not create its run_results.json at {}".format(run_results_path)
        )

    with open(run_results_path, "r", encoding="utf-8") as run_results_file:
        run_results = json.load(run_results_file)
    persisted_results = []
    for test_result in run_results.get("results", []):
        node = test_result.get("node") or {}
        persisted_results.append(
            {
                "test_name": node.get("unique_id", test_result.get("unique_id", "unknown")),
                "status": test_result.get("status", "unknown").lower(),
                "failures": int(test_result.get("failures") or 0),
                "message": test_result.get("message") or "",
            }
        )
    persist_dq_results(kwargs["run_id"], persisted_results)
    if result.returncode:
        raise RuntimeError(
            "dbt test failed with exit code {}.".format(result.returncode)
        )


def test_silver(**kwargs):
    run_dbt_test("dbt_test_silver", DBT_SELECTOR_SILVER, kwargs)


def run_snapshot(**kwargs):
    _, end_date, is_backfill = _run_window(kwargs)
    snapshot_date = end_date
    if is_backfill:
        snapshot_exists, latest_silver_date = _snapshot_state()
        if snapshot_exists:
            logger.info("Skipping dbt snapshot during S3 backfill; snapshots are not backfilled.")
            return
        else:
            if latest_silver_date is None:
                raise RuntimeError("Cannot initialize snapshot: Silver has no loaded observations.")
            snapshot_date = latest_silver_date
            logger.info(
                "Initializing snapshot at latest available Silver date %s; "
                "older history will not be backfilled.",
                snapshot_date,
            )
    variables = json.loads(_vars_json(kwargs))
    variables["snapshot_date"] = snapshot_date.isoformat()
    result = _dbt_command(
        ["snapshot", "--vars", json.dumps(variables)],
        kwargs,
    )
    if result.returncode:
        raise RuntimeError(
            "dbt snapshot failed with exit code {}.".format(result.returncode)
        )

    _run_and_persist_dbt_tests(
        "dbt_snapshot",
        ["tag:snapshot_test"],
        kwargs,
    )


def _snapshot_state():
    database = os.environ.get("DBT_DEV_DATABASE", "")
    schema = os.environ.get("DBT_DEV_SCHEMA", "DEV") + "_SILVER"
    if not re.fullmatch(r"[A-Za-z0-9_$]+", database):
        raise ValueError("DBT_DEV_DATABASE must be a simple Snowflake identifier.")
    if not re.fullmatch(r"[A-Za-z0-9_$]+", schema):
        raise ValueError("DBT_DEV_SCHEMA must be a simple Snowflake identifier.")

    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM {}.INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'EBAY_LISTING_SNAPSHOT'
            """.format(database),
            (schema.upper(),),
        )
        snapshot_exists = cursor.fetchone()[0] > 0
        if snapshot_exists:
            return True, None
        cursor.execute(
            "SELECT MAX(LOAD_DATE) FROM {}.{}.EBAY_DATA_CLEANED".format(
                database,
                schema,
            )
        )
        latest_date = cursor.fetchone()[0]
        if isinstance(latest_date, datetime):
            latest_date = latest_date.date()
        return False, latest_date
    finally:
        cursor.close()
        connection.close()


def run_dbt_gold(**kwargs):
    result = _dbt_command(
        ["run", "--select", "marts", "--vars", _vars_json(kwargs)],
        kwargs,
    )
    if result.returncode:
        raise RuntimeError("dbt Gold run failed with exit code {}.".format(result.returncode))


def test_gold(**kwargs):
    run_dbt_test("dbt_test_gold", DBT_SELECTOR_GOLD, kwargs)


def publish(**kwargs):
    logger.info(
        "Gold tests passed for run_id=%s; no external publishing destination is configured.",
        kwargs["run_id"],
    )


def notify(**kwargs):
    dag_run = kwargs["dag_run"]
    task_instances = dag_run.get_task_instances()
    failed_states = {"failed", "upstream_failed"}
    failed_tasks = [
        task_instance.task_id
        for task_instance in task_instances
        if task_instance.task_id != "notify"
        and str(task_instance.state).lower() in failed_states
    ]
    final_status = "FAILED" if failed_tasks else "SUCCESS"
    run_id = kwargs["run_id"]

    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(
            """
            UPDATE EBAY_DB.OPS.PIPELINE_RUNS
            SET STATUS = %s,
                END_TIME = CURRENT_TIMESTAMP(),
                ROWS_LOADED = COALESCE(
                    (SELECT SUM(ROWS_LOADED)
                     FROM EBAY_DB.OPS.LOAD_AUDIT
                     WHERE RUN_ID = %s),
                    ROWS_LOADED
                ),
                RETRY_COUNT = %s
            WHERE RUN_ID = %s
            """,
            (
                final_status,
                run_id,
                sum(max(task_instance.try_number - 1, 0) for task_instance in task_instances),
                run_id,
            ),
        )
        connection.commit()
    finally:
        cursor.close()
        connection.close()

    logger.info(
        "Pipeline finished: run_id=%s status=%s failed_tasks=%s",
        run_id,
        final_status,
        failed_tasks,
    )


with DAG(
    dag_id="ebay_end_to_end_pipeline",
    default_args=default_args,
    description="Extract eBay -> S3 -> Snowflake Bronze -> Silver -> Gold.",
    schedule_interval="@daily",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    params={
        "start_date": Param("", type="string", description="Optional inclusive S3/dbt start date (YYYY-MM-DD)."),
        "end_date": Param("", type="string", description="Optional inclusive S3/dbt end date (YYYY-MM-DD)."),
    },
    max_active_runs=1,
    tags=["ebay", "bronze", "silver", "gold", "dbt"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=run_ebay_pipeline,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load_bronze_and_audit,
    )

    source_check_task = PythonOperator(
        task_id="source_check",
        python_callable=source_check,
    )

    dbt_run_silver_task = PythonOperator(
        task_id="dbt_run_silver",
        python_callable=run_dbt_silver,
    )

    dbt_test_silver_task = PythonOperator(
        task_id="dbt_test_silver",
        python_callable=test_silver,
    )

    dbt_snapshot_task = PythonOperator(
        task_id="dbt_snapshot",
        python_callable=run_snapshot,
    )

    dbt_run_gold_task = PythonOperator(
        task_id="dbt_run_gold",
        python_callable=run_dbt_gold,
    )

    dbt_test_gold_task = PythonOperator(
        task_id="dbt_test_gold",
        python_callable=test_gold,
    )

    publish_task = PythonOperator(
        task_id="publish",
        python_callable=publish,
    )

    notify_task = PythonOperator(
        task_id="notify",
        python_callable=notify,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    (
        extract_task
        >> load_task
        >> source_check_task
        >> dbt_run_silver_task
        >> dbt_test_silver_task
        >> dbt_snapshot_task
        >> dbt_run_gold_task
        >> dbt_test_gold_task
        >> publish_task
        >> notify_task
    )
