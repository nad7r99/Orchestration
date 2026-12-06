from pyspark.sql import SparkSession
import os 


os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"

def get_spark_session():
         
        spark = SparkSession.builder.appName("sales")\
                                                     .config("spark.jars", "/opt/airflow/jars/postgresql-42.7.4.jar")\
                                                     .getOrCreate()
        
        return spark  