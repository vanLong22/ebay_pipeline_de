from datetime import datetime, timedelta
from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import sys
import os
import logging

# Thiết lập ghi log cho DAG
logger = logging.getLogger("AirflowDAG.EbayPipeline")

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

DAG_DIR = os.path.dirname(os.path.abspath(__file__))
DBT_PROJECT_DIR = os.path.abspath(os.path.join(DAG_DIR, '../jaffle_shop'))
DBT_PROFILES_DIR = DBT_PROJECT_DIR

sys.path.append(os.path.abspath(os.path.join(DAG_DIR, '../include')))
from include.ebay_ingest import scrape_all_ebay_categories, upload_parquet_partitioned_to_s3

default_args = {
    'owner': 'ebay_data_engineer',
    'depends_on_past': False,
    'email_on_failure': True,
    'email': ['longle18704@gmail.com'],
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

def run_ebay_pipeline(**kwargs):
    """Hàm bọc gọi tiến trình cào và đẩy S3 có bắt lỗi ngoại lệ chi tiết"""
    try:
        ds = kwargs['ds'] 
        execution_date_obj = datetime.strptime(ds, '%Y-%m-%d')
        logger.info(f"Bắt đầu chạy luồng cào dữ liệu eBay cho ngày phân vùng: {ds}")
        
        raw_data = scrape_all_ebay_categories()
        if not raw_data:
            raise RuntimeError(
                "Không thu thập được dữ liệu; dừng để tránh load lại file S3 cũ của ngày này."
            )
            
        source_file = upload_parquet_partitioned_to_s3(
            raw_data,
            target_date=execution_date_obj
        )
        logger.info("Hoàn thành xuất sắc nhiệm vụ cào dữ liệu và đồng bộ S3.")
        return source_file
    except Exception:
        logger.exception("Lỗi nghiêm trọng xảy ra trong Task Python cào dữ liệu.")
        raise


def load_bronze_and_audit(**kwargs):
    task_instance = kwargs["ti"]
    run_id = kwargs["run_id"]
    source_file = task_instance.xcom_pull(
        task_ids="scrape_and_push_to_s3_bronze",
        key="return_value",
    )
    if not source_file:
        raise RuntimeError("Không tìm thấy source_file từ task ingestion.")

    escaped_source_file = source_file.replace("'", "''")
    connection = SnowflakeHook(snowflake_conn_id="snowflake_default").get_conn()
    cursor = connection.cursor()
    rows_loaded = 0
    transaction_started = False

    try:
        cursor.execute("""
            CREATE OR REPLACE TEMPORARY TABLE EBAY_DB.BRONZE.TMP_EBAY_LOAD (
                RAW_DATA VARIANT,
                SOURCE_FILE VARCHAR
            )
        """)
        cursor.execute(f"""
            COPY INTO EBAY_DB.BRONZE.TMP_EBAY_LOAD (RAW_DATA, SOURCE_FILE)
            FROM (
                SELECT $1, METADATA$FILENAME
                FROM @EBAY_DB.BRONZE.EBAY_S3_STAGE/
            )
            FILES = ('{escaped_source_file}')
            FILE_FORMAT = (
                FORMAT_NAME = EBAY_DB.BRONZE.EBAY_RAW_PARQUET_FORMAT
            )
            FORCE = TRUE
            ON_ERROR = 'ABORT_STATEMENT'
        """)
        cursor.execute(
            "SELECT COUNT(*) FROM EBAY_DB.BRONZE.TMP_EBAY_LOAD"
        )
        rows_loaded = cursor.fetchone()[0]

        connection.autocommit(False)
        cursor.execute("BEGIN")
        transaction_started = True
        cursor.execute(
            "DELETE FROM EBAY_DB.BRONZE.RAW_EBAY_LISTINGS WHERE SOURCE_FILE = %s",
            (source_file,),
        )
        cursor.execute("""
            INSERT INTO EBAY_DB.BRONZE.RAW_EBAY_LISTINGS
                (RAW_DATA, SRC_FILE_NAME, RUN_ID, SOURCE_FILE, LOADED_AT, LOAD_TIMESTAMP)
            SELECT
                RAW_DATA,
                SOURCE_FILE,
                %s,
                SOURCE_FILE,
                CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
                CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
            FROM EBAY_DB.BRONZE.TMP_EBAY_LOAD
        """, (run_id,))
        cursor.execute("""
            MERGE INTO EBAY_DB.OPS.LOAD_AUDIT AS target
            USING (
                SELECT
                    %s AS RUN_ID,
                    %s AS SOURCE_FILE,
                    %s AS ROWS_LOADED,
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
        """, (run_id, source_file, rows_loaded))
        connection.commit()
        transaction_started = False
        logger.info(
            "Bronze load completed: run_id=%s source_file=%s rows_loaded=%s",
            run_id,
            source_file,
            rows_loaded,
        )
        return rows_loaded
    except Exception:
        if transaction_started:
            connection.rollback()
        cursor.execute("""
            MERGE INTO EBAY_DB.OPS.LOAD_AUDIT AS target
            USING (
                SELECT
                    %s AS RUN_ID,
                    %s AS SOURCE_FILE,
                    %s AS ROWS_LOADED,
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
        """, (run_id, source_file, rows_loaded))
        connection.commit()
        raise
    finally:
        cursor.close()
        connection.close()


with DAG(
    dag_id='ebay_end_to_end_pipeline',
    default_args=default_args,
    description='Pipeline tự động: Cào eBay -> S3 -> Snowflake Bronze -> dbt Transformation & Test',
    schedule_interval='@daily',
    start_date=datetime(2026, 10, 1),
    catchup=False,
    tags=['ebay', 'bronze', 'silver', 'gold', 'dbt'],
) as dag:

    ingest_bronze_task = PythonOperator(
        task_id='scrape_and_push_to_s3_bronze',
        python_callable=run_ebay_pipeline,
        provide_context=True,
    )

    load_to_snowflake_bronze = PythonOperator(
        task_id='load_s3_to_snowflake_bronze',
        python_callable=load_bronze_and_audit,
        provide_context=True,
    )

    dbt_build_pipeline = BashOperator(
        task_id='dbt_build_entire_pipeline',
        bash_command=(
            f'dbt deps --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR} && '
            f'dbt build --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select +dq_check ebay_data_cleaned ebay_data_json_expanded marts'
        ),
    )

    ingest_bronze_task >> load_to_snowflake_bronze >> dbt_build_pipeline