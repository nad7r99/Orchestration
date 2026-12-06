from pyspark.sql import functions as F
from pyspark.sql.window import Window
from config.settings import read, write


def sales_transformations(spark):

    sales_df = read(spark, 'bronze.sales')

    sales_df = sales_df.select(
        F.col("Product_ID"),
        F.col("Sale_Date"),
        F.col("Sales_Rep"),
        F.col("Region"),
        F.col("Sales_Amount"),
        F.col("Quantity_Sold"),
        F.col("Product_Category"),
        F.col("Unit_Cost"),
        F.col("Unit_Price"),
        F.col("Customer_Type"),
        F.col("Discount"),
        F.col("Payment_Method"),
        F.col("Sales_Channel"),
        F.col("Region_and_Sales_Rep")
    )

    # Trim whitespace from string columns

    for col in sales_df.schema.fields:
        if isinstance(col.dataType, F.StringType):
            sales_df = sales_df.withColumn(col.name, F.trim(col.name))


    wind = Window.partitionBy('Product_ID', 'Sale_Date', 'Sales_Rep').orderBy(F.col('Sale_Date').desc())


    sales_df = sales_df.withColumn('row_number', F.row_number().over(wind)).filter(F.col('row_number') == 1).drop('row_number')


    write(sales_df, 'silver.sales')

    return 'silver.sales'
