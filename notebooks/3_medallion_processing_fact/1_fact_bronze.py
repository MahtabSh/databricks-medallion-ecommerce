# Databricks notebook source
# Ingests daily order_items CSV files from the landing zone into the Bronze Delta table.
# All columns are kept as StringType to preserve raw values without any transformation.

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F

# COMMAND ----------

catalog_name = "ecommerce"

# COMMAND ----------

# All fields ingested as StringType — numeric/date columns contain anomalies
# (e.g. quantity="Two", unit_price="$11", discount_pct="10%") that are cleaned in Silver.
order_items_schema = StructType([
    StructField("dt",                 StringType(), True),
    StructField("order_ts",           StringType(), True),
    StructField("customer_id",        StringType(), True),
    StructField("order_id",           StringType(), True),
    StructField("item_seq",           StringType(), True),
    StructField("product_id",         StringType(), True),
    StructField("quantity",           StringType(), True),
    StructField("unit_price_currency",StringType(), True),
    StructField("unit_price",         StringType(), True),
    StructField("discount_pct",       StringType(), True),
    StructField("tax_amount",         StringType(), True),
    StructField("channel",            StringType(), True),
    StructField("coupon_code",        StringType(), True),
])

# COMMAND ----------

# Glob pattern picks up all daily landing files (order_items_YYYY-MM-DD.csv)
raw_data_path = "/Volumes/ecommerce/source_data/raw/order_items/landing/*.csv"

# COMMAND ----------

df = spark.read.option("header", "true")\
    .option("delimiter", ",")\
    .schema(order_items_schema)\
    .csv(raw_data_path)\
    .withColumn("file_name", F.col("_metadata.file_path"))\
    .withColumn("ingest_timestamp", F.current_timestamp())

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

df.write.format("delta")\
    .mode("overwrite")\
    .option("mergeSchema", "true")\
    .saveAsTable(f"{catalog_name}.bronze.brz_order_items")

# COMMAND ----------
