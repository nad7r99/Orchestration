import os

### 'jdbc:postgresql://<host>:<port>/<database>'

JDBC_URL = (f"jdbc:postgresql://{os.getenv('DB_HOST', 'postgres')}:"
            f"{os.getenv('DB_PORT', '5432')}/postgres")


PROPS = {"user": "postgres", 
         "password": "123456",
         "driver": "org.postgresql.Driver"}


def read(spark, table):
    return spark.read.jdbc(JDBC_URL, table, properties=PROPS)


def write(df, table):
    (df.write.mode("overwrite").option("truncate", "true")
       .jdbc(JDBC_URL, table, properties=PROPS))