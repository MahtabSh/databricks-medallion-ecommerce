# Databricks notebook source
# MAGIC %md
# MAGIC ## Dimensions: Bronze to Silver
# MAGIC Reads Bronze dimension tables, applies reusable transformations, and
# MAGIC persists the cleaned Silver tables.

# COMMAND ----------

import sys
from pathlib import Path

# Databricks may execute a notebook with its own directory as the working
# directory. Add the bundle root so the shared ``src`` package is importable.
for parent in (Path.cwd(), *Path.cwd().parents):
    if (parent / "src" / "transformations").is_dir():
        sys.path.insert(0, str(parent))
        break

from src.transformations.silver import (
    clean_brands,
    clean_categories,
    clean_customers,
    clean_dates,
    clean_products,
)

catalog_name = "ecommerce"

# COMMAND ----------

tables = {
    "slv_brands": clean_brands(spark.table(f"{catalog_name}.bronze.brz_brands")),
    "slv_products": clean_products(spark.table(f"{catalog_name}.bronze.brz_product")),
    "slv_customers": clean_customers(
        spark.table(f"{catalog_name}.bronze.brz_customers")
    ),
    "slv_date": clean_dates(spark.table(f"{catalog_name}.bronze.brz_date")),
    "slv_category": clean_categories(
        spark.table(f"{catalog_name}.bronze.brz_category")
    ),
}

# COMMAND ----------

for table_name, dataframe in tables.items():
    (
        dataframe.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(f"{catalog_name}.silver.{table_name}")
    )
