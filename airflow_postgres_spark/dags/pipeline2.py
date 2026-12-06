from airflow.sdk import dag
from airflow.decorators import task
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine
from airflow.providers.standard.operators.python import PythonOperator
from airflow.models import Variable

engine = create_engine(
    "postgresql+psycopg2://postgres:123456@postgres:5432/postgres"
)



default_args = {
    "owner": "Nader",
    "retries": 3,
    "retry_delay": timedelta(minutes=5)
}



@dag(
    dag_id="postgres_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(days=1),
    catchup=False
) 
def etl_pipeline():

    @task()
    def etl(): 

        df = pd.read_sql('select * from students', con=engine)



        df['name'] = df['name'].str.title()

        df.to_sql('students', con=engine, if_exists='replace', index=False)

    etl()


etl_dag = etl_pipeline()