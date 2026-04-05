# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver to Gold
# MAGIC Computes business metrics and writes the central fact table `gld_fact_order_items`:
# MAGIC - Derives gross_amount, discount_amount, and net sale_amount
# MAGIC - Adds date_id (integer surrogate key) for efficient joins to gld_dim_date
# MAGIC - Adds coupon_flag (1/0) for easy coupon usage analysis
# MAGIC - Converts sale_amount to INR using static FX rates

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType, FloatType

# COMMAND ----------

catalog_name = 'ecommerce'

# COMMAND ----------

df = spark.table(f"{catalog_name}.silver.slv_order_items")
display(df.limit(3))

# COMMAND ----------

# gross_amount = quantity × unit_price (before discounts and tax)
df = df.withColumn(
    "gross_amount",
    F.col("quantity")*F.col("unit_price")
)

# COMMAND ----------

# discount_amount = ceil(gross_amount × discount_pct / 100)
# Ceiling ensures we never under-charge the customer due to rounding
df = df.withColumn(
    "discount_amount",
    F.ceil(F.col("gross_amount") * (F.col("discount_pct") / 100.0))
)


# COMMAND ----------

# net sale_amount = gross_amount − discount_amount + tax_amount
df = df.withColumn(
    "sale_amount",
    F.col("gross_amount") - F.col("discount_amount") + F.col("tax_amount")
)

# COMMAND ----------

# date_id is an integer surrogate key in YYYYMMDD format (e.g. 20250801).
# Matches the date_id computed in gld_dim_date for efficient Star Schema joins.
df = df.withColumn("date_id", F.date_format(F.col("dt"), "yyyyMMdd").cast(IntegerType()))


# COMMAND ----------

# Binary flag: 1 if a coupon was used, 0 otherwise — simplifies coupon adoption metrics
df = df.withColumn(
    "coupon_flag",
    F.when(F.col("coupon_code").isNotNull(), F.lit(1))
     .otherwise(F.lit(0))
)


# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

# Static FX rates (to INR) for the currencies present in the dataset.
# These rates are fixed at pipeline build time; update periodically for accuracy.
fx_rates = {
    "INR": 1.00,
    "AED": 24.18,
    "AUD": 57.55,
    "CAD": 62.93,
    "GBP": 117.98,
    "SGD": 68.18,
    "USD": 88.29,
}
rates = [(k, float(v)) for k, v in fx_rates.items()]
rates_df = spark.createDataFrame(rates, ["currency", "inr_rate"])
rates_df.show()

# COMMAND ----------

# Join on upper-trimmed currency code to guard against case/whitespace differences in the source
df = (
    df.join(
        rates_df,
        rates_df.currency == F.upper(F.trim(F.col("unit_price_currency"))),
        "left"
    )
    .withColumn("sale_amount_inr", F.col("sale_amount") * F.col("inr_rate"))
    .withColumn("sale_amount_inr", F.ceil(F.col("sale_amount_inr")))  # round up to nearest rupee
)

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# Select and rename columns to the canonical Gold schema
orders_gold_df = df.select(
    F.col("date_id"),
    F.col("dt").alias("transaction_date"),
    F.col("order_ts").alias("transaction_ts"),
    F.col("order_id").alias("transaction_id"),
    F.col("customer_id"),
    F.col("item_seq").alias("seq_no"),
    F.col("product_id"),
    F.col("channel"),
    F.col("coupon_code"),
    F.col("coupon_flag"),
    F.col("unit_price_currency"),
    F.col("quantity"),
    F.col("unit_price"),
    F.col("gross_amount"),
    F.col("discount_pct").alias("discount_percent"),
    F.col("discount_amount"),
    F.col("tax_amount"),
    F.col("sale_amount").alias("net_amount"),
    F.col("sale_amount_inr").alias("net_amount_inr")
)

# COMMAND ----------

display(orders_gold_df.limit(5))

# COMMAND ----------

orders_gold_df.write.format("delta")\
    .mode("overwrite")\
    .option("mergeSchema", "true")\
    .saveAsTable(f"{catalog_name}.gold.gld_fact_order_items")

# COMMAND ----------

spark.sql(f"SELECT count(*) FROM {catalog_name}.gold.gld_fact_order_items").show()

# COMMAND ----------
