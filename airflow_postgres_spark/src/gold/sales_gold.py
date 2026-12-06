import os
from pyspark.sql import functions as F
from config.settings import read, write


def build_gold(spark, silver_table="silver.sales"):
    s = read(spark, silver_table)

    fact = (s
        .withColumn("region_name", F.split("Region_and_Sales_Rep", "-").getItem(0))
        .withColumn("year_month", F.date_format("Sale_Date", "yyyy-MM"))
        .withColumn("quarter", F.quarter("Sale_Date"))
        .withColumn("unit_margin", F.col("Unit_Price") - F.col("Unit_Cost"))
        .withColumn("margin_pct", (F.col("Unit_Price") - F.col("Unit_Cost")) / F.col("Unit_Price"))
        .withColumn("discount_amount", F.col("Sales_Amount") * F.col("Discount")))
    write(fact, "gold.fact_sales")

    monthly = (fact.groupBy("year_month", "region_name", "Product_Category")
        .agg(F.round(F.sum("Sales_Amount"), 2).alias("total_sales"),
             F.sum("Quantity_Sold").alias("total_qty"),
             F.count("*").alias("orders"),
             F.round(F.avg("Discount"), 3).alias("avg_discount"),
             F.round(F.avg("margin_pct"), 3).alias("avg_margin_pct")))
    write(monthly, "gold.sales_monthly")

    reps = (fact.groupBy("Sales_Rep", "region_name")
        .agg(F.round(F.sum("Sales_Amount"), 2).alias("total_sales"),
             F.count("*").alias("orders"),
             F.round(F.avg("Sales_Amount"), 2).alias("avg_order_value"),
             F.round(F.avg("Discount"), 3).alias("avg_discount")))
    write(reps, "gold.rep_performance")

    channel = (fact.groupBy("Sales_Channel", "Payment_Method")
        .agg(F.round(F.sum("Sales_Amount"), 2).alias("total_sales"),
             F.count("*").alias("orders"),
             F.round(F.avg("Sales_Amount"), 2).alias("avg_order_value")))
    write(channel, "gold.channel_payment")

    customers = (fact.groupBy("Customer_Type", "Product_Category")
        .agg(F.round(F.sum("Sales_Amount"), 2).alias("total_sales"),
             F.count("*").alias("orders"),
             F.round(F.avg("Discount"), 3).alias("avg_discount")))
    write(customers, "gold.customer_summary")

    spark.stop()

    return ["gold.fact_sales", "gold.sales_monthly", "gold.rep_performance",
            "gold.channel_payment", "gold.customer_summary"]