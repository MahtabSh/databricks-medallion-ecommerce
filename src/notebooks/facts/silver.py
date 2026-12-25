# Databricks notebook source
# MAGIC %md
# MAGIC ## Facts: Bronze to Silver
# MAGIC Cleans and type-casts order items with the reusable Silver transformation.

# COMMAND ----------

import sys
from pathlib import Path

for parent in (Path.cwd(), *Path.cwd().parents):
    if (parent / "src" / "transformations").is_dir():
        sys.path.insert(0, str(parent))
        break

from src.transformations.silver import clean_order_items

catalog_name = "ecommerce"

# COMMAND ----------

bronze_order_items = spark.table(f"{catalog_name}.bronze.brz_order_items")
silver_order_items = clean_order_items(bronze_order_items)

# COMMAND ----------

(
    silver_order_items.write.format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .saveAsTable(f"{catalog_name}.silver.slv_order_items")
)
