from datetime import datetime, timedelta

import psycopg2
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, task

from src.api_bronze.fetch_api import load_bronze, PG


def run_sql(sql):
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql)
    finally:
        conn.close()


@dag(
    dag_id="api_posts_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["api", "medallion"],
)
def api_pipeline():

    @task(execution_timeout=timedelta(minutes=10))
    def extract_to_bronze():
        n = load_bronze()
        if n == 0:
            raise AirflowSkipException("No new records")  
        return n

    @task
    def transform_silver():
        run_sql("""
            CREATE SCHEMA IF NOT EXISTS silver;
            DROP TABLE IF EXISTS silver.posts;
            CREATE TABLE silver.posts AS
            SELECT id, user_id, trim(title) AS title, trim(body) AS body, loaded_at
            FROM bronze.api_posts
            WHERE title IS NOT NULL;
        """)

    @task
    def build_gold():
        run_sql("""
            CREATE SCHEMA IF NOT EXISTS gold;
            DROP TABLE IF EXISTS gold.posts_per_user;
            CREATE TABLE gold.posts_per_user AS
            SELECT user_id, count(*) AS posts FROM silver.posts GROUP BY 1;
        """)

    extract_to_bronze() >> transform_silver() >> build_gold()


api = api_pipeline()