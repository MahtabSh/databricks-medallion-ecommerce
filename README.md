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
├── resources/
│   └── data/               # Local sample/source data
│       ├── brands/         # Static dimension CSV
│       ├── category/       # Static dimension CSV
│       ├── customers/      # Static dimension CSV
│       ├── date/           # Static dimension CSV
│       ├── products/       # Static dimension CSV
│       └── order_items/
│           └── landing/    # Daily fact CSVs (order_items_YYYY-MM-DD.csv)
│
├── src/
│   ├── notebooks/                            # Databricks entry points and table I/O
│   │   ├── setup/create_catalog.py
│   │   ├── dimensions/{bronze,silver,gold}.py
│   │   └── facts/{bronze,silver,gold}.py
│   ├── transformations/                      # Reusable, locally testable PySpark rules
│   │   ├── silver.py
│   │   └── gold.py
│   └── jobs/                                 # Databricks Asset Bundle job resources
│       ├── dim_processing.yml
│       ├── fact_processing.yml
│       └── ecommerce_daily_update_data.yml
├── tests/
│   ├── unit/                                 # Individual transformation rules
│   └── integration/                          # Bronze-shaped input through Gold output
├── databricks.yml                            # Asset Bundle root configuration
└── pyproject.toml                            # Package and pytest configuration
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
- An `ecommerce` catalog created (or run `src/notebooks/setup/create_catalog.py`)
- Source CSV files uploaded to `/Volumes/ecommerce/source_data/raw/`

### Steps

1. **Install local development dependencies**:
   ```bash
   python -m pip install -e ".[dev]"
   ```
2. **Run tests**:
   ```bash
   pytest
   pytest -m "not integration"  # unit tests only
   ```
3. **One-time setup** — Run `src/notebooks/setup/create_catalog.py` to create the catalog and schemas.
4. **Deploy jobs** — Validate and deploy the Databricks Asset Bundle:
   ```bash
   databricks bundle validate
   databricks bundle deploy
   ```
5. **Run manually** — Trigger `ecommerce_daily_update_data` from the Databricks Jobs UI,
   or run each notebook in order:
   - `1_dim_bronze` → `1_dim_silver` → `1_dim_gold`
   - `1_fact_bronze` → `2_fact_silver` → `3_fact_gold`
6. **Scheduled run** — The orchestrator job runs automatically at 23:59 Europe/Berlin every day.
