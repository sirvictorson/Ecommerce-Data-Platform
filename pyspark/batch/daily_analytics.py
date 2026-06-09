from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("DailyAnalytics") \
    .getOrCreate()

orders_df = spark.read.parquet(
    "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/data/orders"
)

print("\n===== TOTAL REVENUE =====")
orders_df.agg(
    sum("order_value").alias("total_revenue")
).show()

print("\n===== TOTAL ORDERS =====")
orders_df.agg(
    count("*").alias("total_orders")
).show()

print("\n===== AVERAGE ORDER VALUE =====")
orders_df.agg(
    avg("order_value").alias("avg_order_value")
).show()

print("\n===== TOP PRODUCTS =====")
orders_df.groupBy(
    "product_name"
).agg(
    count("*").alias("orders"),
    round(sum("order_value"), 2).alias("revenue")
).orderBy(
    desc("revenue")
).show()

print("\n===== TOP CUSTOMERS =====")
orders_df.groupBy(
    "user_id",
    "username"
).agg(
    count("*").alias("orders"),
    round(sum("order_value"), 2).alias("spend")
).orderBy(
    desc("spend")
).show()

print("\n===== SALES BY COUNTRY =====")
orders_df.groupBy(
    "country"
).agg(
    count("*").alias("orders"),
    round(sum("order_value"), 2).alias("revenue")
).orderBy(
    desc("revenue")
).show()

spark.stop()