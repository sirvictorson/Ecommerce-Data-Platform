from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("OrderProcessor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# --------------------------------------------------
# Schema
# --------------------------------------------------

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("payment_method", StringType(), True),
    StructField("order_timestamp", StringType(), True)
])

# --------------------------------------------------
# Kafka Source
# --------------------------------------------------

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders_raw") \
    .option("startingOffsets", "latest") \
    .load()

orders_df = raw_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# --------------------------------------------------
# Reference Data
# --------------------------------------------------

products_df = spark.read.csv(
    "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/data/reference/reference_products.csv",
    header=True,
    inferSchema=True
)

users_df = spark.read.csv(
    "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/data/reference/reference_users.csv",
    header=True,
    inferSchema=True
)

# --------------------------------------------------
# Enrichment
# --------------------------------------------------

enriched_df = orders_df \
    .join(products_df, "product_id", "left") \
    .join(users_df, "user_id", "left") \
    .withColumn(
        "order_value",
        col("quantity") * col("price")
    )

# --------------------------------------------------
# Inventory Validation
# --------------------------------------------------

validated_df = enriched_df.withColumn(
    "inventory_status",
    when(
        col("quantity") <= col("stock_qty"),
        "VALID"
    ).otherwise(
        "OUT_OF_STOCK"
    )
)

valid_orders = validated_df.filter(
    col("inventory_status") == "VALID"
)

parquet_query = valid_orders.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option(
        "path",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/data/orders"
    ) \
    .option(
        "checkpointLocation",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/checkpoints/orders_parquet"
    ) \
    .start()

invalid_orders = validated_df.filter(
    col("inventory_status") == "OUT_OF_STOCK"
)

# --------------------------------------------------
# Send Valid Orders to Kafka
# --------------------------------------------------

valid_json = valid_orders.select(
    to_json(struct("*")).alias("value")
)

valid_query = valid_json.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "orders_validated") \
    .option(
        "checkpointLocation",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/checkpoints/orders_validated"
    ) \
    .start()

# --------------------------------------------------
# Send Invalid Orders to Kafka
# --------------------------------------------------

invalid_json = invalid_orders.select(
    to_json(struct("*")).alias("value")
)

invalid_query = invalid_json.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "invalid_orders") \
    .option(
        "checkpointLocation",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/checkpoints/invalid_orders"
    ) \
    .start()

# --------------------------------------------------
# KPI 1 - Revenue
# --------------------------------------------------

revenue_df = valid_orders.groupBy() \
    .agg(
        sum("order_value").alias("total_revenue")
    )

revenue_query = revenue_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option(
        "checkpointLocation",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/checkpoints/revenue"
    ) \
    .start()

# --------------------------------------------------
# KPI 2 - Orders By Product
# --------------------------------------------------

product_df = valid_orders.groupBy(
    "product_name"
).count()

product_query = product_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option(
        "checkpointLocation",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/checkpoints/product"
    ) \
    .start()

# --------------------------------------------------
# KPI 3 - Orders By Country
# --------------------------------------------------

country_df = valid_orders.groupBy(
    "country"
).count()

country_query = country_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option(
        "checkpointLocation",
        "/Users/sirvictorson/Desktop/data_eng_course/streaming/ecommerce-order-platform/checkpoints/country"
    ) \
    .start()

spark.streams.awaitAnyTermination()