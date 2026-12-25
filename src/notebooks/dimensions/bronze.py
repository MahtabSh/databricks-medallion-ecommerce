# Databricks notebook source
# MAGIC %md
# MAGIC ## Dimensions: raw sources to Bronze
# MAGIC Reads raw CSV files from Unity Catalog Volumes and writes them to Delta tables
# MAGIC with no transformation — just schema enforcement and audit metadata columns.

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructField,
    StringType,
    IntegerType,
    DateType,
    StructType,
    TimestampType,
    FloatType,
)


# COMMAND ----------

catalog_name = "ecommerce"

# COMMAND ----------

brand_schema = StructType(
    [
        StructField("brand_code", StringType(), False),
        StructField("brand_name", StringType(), True),
        StructField("category_code", StringType(), True),
    ]
)

# COMMAND ----------

raw_data_path = "/Volumes/ecommerce/source_data/raw/brands/*.csv"

# COMMAND ----------

df = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(brand_schema)
    .csv(raw_data_path)
)

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

# _metadata.file_path is a Databricks Auto Loader built-in column that captures the
# source file path — useful for lineage tracking and debugging data anomalies.
df = df.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
    "ingested_at", F.current_timestamp()
)
display(df.limit(5))

# COMMAND ----------

df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
    f"{catalog_name}.bronze.brz_brands"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Category

# COMMAND ----------

category_schema = StructType(
    [
        StructField("category_code", StringType(), False),
        StructField("category_name", StringType(), True),
    ]
)

# COMMAND ----------

raw_data_path = "/Volumes/ecommerce/source_data/raw/category/*.csv"

# COMMAND ----------

df_category = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(category_schema)
    .csv(raw_data_path)
)

# COMMAND ----------

df_category = df_category.withColumn(
    "_source_file", F.col("_metadata.file_path")
).withColumn("ingested_at", F.current_timestamp())

# COMMAND ----------

display(df_category.limit(5))

# COMMAND ----------

df_category.write.format("delta").mode("overwrite").option(
    "mergeSchema", "true"
).saveAsTable(f"{catalog_name}.bronze.brz_category")

# COMMAND ----------

# MAGIC %md
# MAGIC Products

# COMMAND ----------

product_schema = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("sku", StringType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand_code", StringType(), True),
        StructField("color", StringType(), True),
        StructField("size", StringType(), True),
        StructField("material", StringType(), True),
        StructField(
            "weight_grams", StringType(), True
        ),  # StringType: raw data contains values like "305g" — cleaned in Silver
        StructField(
            "length_cm", StringType(), True
        ),  # StringType: raw data uses commas as decimal separators — cleaned in Silver
        StructField("width_cm", FloatType(), True),
        StructField("height_cm", FloatType(), True),
        StructField("rating_count", IntegerType(), True),
        StructField("file_name", StringType(), False),
        StructField("ingest_timestamp", TimestampType(), False),
    ]
)


# COMMAND ----------

product_raw_data_path = "/Volumes/ecommerce/source_data/raw/products/*.csv"


# COMMAND ----------


product_df = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(product_schema)
    .csv(product_raw_data_path)
)


# COMMAND ----------

product_df = product_df.withColumn(
    "_source_file", F.col("_metadata.file_path")
).withColumn("ingested_at", F.current_timestamp())
display(product_df.limit(5))

# COMMAND ----------

product_df.write.format("delta").mode("overwrite").option(
    "mergeSchema", "true"
).saveAsTable(f"{catalog_name}.bronze.brz_product")

# COMMAND ----------

# MAGIC %md
# MAGIC Customers

# COMMAND ----------

customers_schema = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("phone", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("country", StringType(), True),
        StructField("state", StringType(), True),
    ]
)

# COMMAND ----------

customers_raw_data_path = "/Volumes/ecommerce/source_data/raw/customers/*.csv"


# COMMAND ----------

customers_df = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(customers_schema)
    .csv(customers_raw_data_path)
)

# COMMAND ----------

customers_df = customers_df.withColumn(
    "_source_file", F.col("_metadata.file_path")
).withColumn("ingested_at", F.current_timestamp())
display(customers_df.limit(5))

# COMMAND ----------

customers_df.write.format("delta").mode("overwrite").option(
    "mergeSchema", "true"
).saveAsTable(f"{catalog_name}.bronze.brz_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC Date

# COMMAND ----------

date_schema = StructType(
    [
        StructField("date", StringType(), True),
        StructField("year", IntegerType(), True),
        StructField("day_name", StringType(), True),
        StructField("quarter", IntegerType(), True),
        StructField("week_of_year", IntegerType(), True),
    ]
)

# COMMAND ----------

date_raw_data_path = "/Volumes/ecommerce/source_data/raw/date/*.csv"


# COMMAND ----------

date_df = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(date_schema)
    .csv(date_raw_data_path)
)


# COMMAND ----------

date_df = date_df.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
    "ingested_at", F.current_timestamp()
)
display(date_df.limit(5))

# COMMAND ----------

date_df.write.format("delta").mode("overwrite").option(
    "mergeSchema", "true"
).saveAsTable(f"{catalog_name}.bronze.brz_date")

# COMMAND ----------
