from airflow.sdk import dag
from airflow.decorators import task
from datetime import datetime, timedelta
from airflow.providers.standard.operators.python import PythonOperator

from src.bronze_layer.sales_extract import Bronze_layer
from src.silver_layer.sales_transformations import sales_transformations
from src.spark_session import get_spark_session
from src.gold_layer.sales_gold import build_gold
from airflow.exceptions import AirflowSkipException


default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }



@dag(
    dag_id="sales_dag",
    default_args=default_args,
    description="A DAG for sales data extraction and transformation",
    start_date=datetime(2023, 1, 1),
    schedule=timedelta(days=1),
    catchup=False
)


def sales_dag():

    @task
    def extract_sales_data():

        spark = get_spark_session()

        try:

            extract = Bronze_layer(spark)

        finally:
            spark.stop()     


    @task
    def transform_sales_data():


        spark = get_spark_session()

        try:
            transformed_data = sales_transformations(spark)

        finally:
            spark.stop()

        return transformed_data

    @task
    def gold_sales_data():
        spark = get_spark_session()

        try:
            gold_tables = build_gold(spark)

        finally:
            spark.stop()

        return gold_tables
    


    extract_sales_data() >> transform_sales_data() >> gold_sales_data() 

etl_pipeline = sales_dag()