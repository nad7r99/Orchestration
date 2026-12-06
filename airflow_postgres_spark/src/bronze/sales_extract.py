import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, TimestampType

from config.settings import PROPS, read, write


def Bronze_layer(spark):


    sales_schema = StructType([
        StructField("Product_ID",         IntegerType(), True),
        StructField("Sale_Date",          DateType(), True),
        StructField("Sales_Rep",          StringType(), True),
        StructField("Region",             StringType(), True),
        StructField("Sales_Amount",       FloatType(), True),
        StructField("Quantity_Sold",      IntegerType(), True),
        StructField("Product_Category",   StringType(), True),
        StructField("Unit_Cost",          FloatType(), True),
        StructField("Unit_Price",         FloatType(), True),
        StructField("Customer_Type",      StringType(), True),
        StructField("Discount",           FloatType(), True),
        StructField("Payment_Method",     StringType(), True),
        StructField("Sales_Channel",      StringType(), True),
        StructField("Region_and_Sales_Rep", StringType(), True)

    ])

    sales_df = spark.read.csv('opt/airflow/DataSets/sales_data.csv', header=True, schema=sales_schema)

    sales_df = sales_df.withColumn('source_file', F.col('_metadata.file_path'))\
                       .withColumn('ingestion_date', F.current_timestamp())

    write(sales_df, 'bronze.sales')

    return "bronze.sales"

