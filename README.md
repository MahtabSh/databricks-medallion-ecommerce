# E-Commerce Medallion Architecture on Databricks

An end-to-end data pipeline built on **Databricks** and **Delta Lake** that implements the Medallion Architecture (Bronze → Silver → Gold) for an e-commerce dataset. The pipeline processes dimension tables (products, customers, brands, categories, dates) and a high-volume daily fact table (order items), scheduled via Databricks Asset Bundles jobs.

---

## Architecture Overview

```
Raw CSV Files (Unity Catalog Volumes)
        │
        ▼
┌───────────────────────────────────────────────┐
│                  BRONZE LAYER                 │
│  Raw ingestion — schema enforcement only      │
│  + _source_file (lineage) + ingested_at       │
│                                               │
│  brz_brands   brz_category   brz_product      │
│  brz_customers   brz_date   brz_order_items   │
└───────────────────────┬───────────────────────┘
                        │
                        ▼
┌───────────────────────────────────────────────┐
│                  SILVER LAYER                 │
│  Cleaned & validated data                     │
│  Nulls handled, types cast, typos corrected   │
│  Deduplication, normalisation                 │
│                                               │
│  slv_brands   slv_category   slv_products     │
│  slv_customers   slv_date   slv_order_items   │
└───────────────────────┬───────────────────────┘
                        │
                        ▼
┌───────────────────────────────────────────────┐
│                   GOLD LAYER                  │
│  Business-ready Star Schema                   │
│  Enriched dimensions + derived metrics        │
│                                               │
│  gld_dim_products   gld_dim_customers         │
│  gld_dim_date       gld_fact_order_items      │
└───────────────────────────────────────────────┘
```

---

## Project Structure

```
.
├── data/
│   ├── brands/             # Static dimension CSV
│   ├── category/           # Static dimension CSV
│   ├── customers/          # Static dimension CSV
│   ├── date/               # Static dimension CSV
│   ├── products/           # Static dimension CSV
│   └── order_items/
│       └── landing/        # Daily fact CSVs (order_items_YYYY-MM-DD.csv)
│
├── notebooks/
│   ├── 1_setup/
│   │   └── setup.py                          # Creates catalog + 3 schemas (run once)
│   ├── 2_medallion_processing_dim/
│   │   ├── 1_dim_bronze.py                   # Ingest all dimension tables
│   │   ├── 1_dim_silver.py                   # Clean & validate dimension tables
│   │   └── 1_dim_gold.py                     # Enrich & denormalize to Gold
│   └── 3_medallion_processing_fact/
│       ├── 1_fact_bronze.py                  # Ingest daily order_items files
│       ├── 2_fact_silver.py                  # Clean & type-cast order_items
│       └── 3_fact_gold.py                    # Derive business metrics + FX conversion
│
└── jobs/
    ├── dim_processing.yml                    # Databricks job: Bronze→Silver→Gold for dims
    ├── fact_processing.yml                   # Databricks job: Bronze→Silver→Gold for facts
    └── ecommerce_daily_update_data.yml       # Orchestrator job: runs dim then fact daily
```

---

## Data Model (Gold Layer)

### Fact Table

| Table | Description |
|-------|-------------|
| `gld_fact_order_items` | One row per order line item. Contains quantity, unit_price, gross/discount/net amounts, FX-converted amount in INR, coupon flag, and surrogate `date_id` for joining to the date dimension. |

### Dimension Tables

| Table | Description |
|-------|-------------|
| `gld_dim_products` | Product catalogue enriched with brand name and category name. |
| `gld_dim_customers` | Customer records enriched with a geographic region label (derived from country + state). |
| `gld_dim_date` | Date dimension with year, month_name, day_name, is_weekend flag, quarter (e.g. "Q3-2025"), and week label. Integer `date_id` (YYYYMMDD) as surrogate key. |

---

## Key Data Quality Steps

### Dimension Silver
| Table | Issues Fixed |
|-------|-------------|
| Brands | Trim whitespace from brand_name; remove non-alphanumeric chars from brand_code; map full category names back to short codes (e.g. `GROCERY` → `GRCY`) |
| Products | Strip `"g"` unit from weight_grams and cast to int; replace comma decimal separators in length_cm; uppercase category/brand codes; fix material misspellings (`Coton` → `Cotton`); abs() on negative rating counts |
| Customers | Drop rows with null customer_id; fill null phone with `"Not Available"` |
| Date | Parse `dd-MM-yyyy` strings to DateType; deduplicate on date; abs() on negative week numbers; format quarter as `Q3-2025` and week as `Week32-2025` |
| Category | Deduplicate on category_code; uppercase |

### Fact Silver
- Deduplicate on `(order_id, item_seq)` composite key
- Normalise quantity (e.g. `"Two"` → `2`)
- Strip `$` from unit_price, `%` from discount_pct
- Replace `"No Coupon"` with NULL in coupon_code
- Standardise channel labels (`"web"` → `"website"`, `"app"` → `"Mobile"`)
- Handle two timestamp formats with `coalesce(to_timestamp(...), to_timestamp(...))`

---

## Pipeline Scheduling

Jobs are defined as **Databricks Asset Bundle** (DAB) YAML and scheduled at 23:59 Europe/Berlin:

```
ecommerce_daily_update_data  (orchestrator)
├── dim_processing           (Bronze → Silver → Gold for all dimension tables)
└── fact_processing          (Bronze → Silver → Gold for order_items)
         depends_on dim_processing
```

---

## Tech Stack

| Tool | Purpose |
|------|---------|
| **Databricks** | Unified analytics platform, notebook execution, job scheduling |
| **Apache Spark (PySpark)** | Distributed data processing |
| **Delta Lake** | ACID-compliant storage format with schema enforcement |
| **Unity Catalog** | Centralized data governance (catalog / schema / volume) |
| **Databricks Asset Bundles** | Infrastructure-as-code for job definitions |

---

## How to Run

### Prerequisites
- Databricks workspace with Unity Catalog enabled
- A `ecommerce` catalog created (or run `notebooks/1_setup/setup.py`)
- Source CSV files uploaded to `/Volumes/ecommerce/source_data/raw/`

### Steps

1. **One-time setup** — Run `notebooks/1_setup/setup.py` to create the catalog and schemas.
2. **Deploy jobs** — Use the Databricks CLI with the Asset Bundle YAMLs in `jobs/`:
   ```bash
   databricks bundle deploy
   ```
3. **Run manually** — Trigger `ecommerce_daily_update_data` from the Databricks Jobs UI,  
   or run each notebook in order:
   - `1_dim_bronze` → `1_dim_silver` → `1_dim_gold`
   - `1_fact_bronze` → `2_fact_silver` → `3_fact_gold`
4. **Scheduled run** — The orchestrator job runs automatically at 23:59 CET every day.
