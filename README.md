# Olist E-Commerce Data Lakehouse Pipeline

A end-to-end data engineering pipeline built on **Databricks** using **PySpark** and **Delta Lake**, implementing the **Medallion Architecture** (Raw → Bronze → Silver → Gold) on the **Olist Brazilian E-Commerce public dataset**. The pipeline is orchestrated as a **Databricks Job**, with each layer implemented as a notebook that chains into the next via `%run`.

---

## Architecture

```mermaid
flowchart TD
    A["📥 Raw CSV files\nVolume: olist_catalog.raw.raw_files\n9 source files"]
    B["⚙️ Ingestion\nReads 9 source CSVs\n(Ingestion.py)"]
    C["🥉 Bronze layer\nSchema: bronze — raw Delta\n9 tables, 1:1 with source"]
    D["🔍 Data quality checks\nNulls, PKs, value ranges\nCompleteness scoring"]
    E["🥈 Silver layer\nSchema: silver — cleaned &amp; conformed\nDedup, type casts, date parsing"]
    F["🥇 Gold layer\nSchema: gold — star schema\n4 dimensions + fact_orders"]
    G["📊 BI / analytics\nBusiness-ready tables"]

    A --> B --> C --> D --> E --> F --> G

    classDef land fill:#F1EFE8,stroke:#5F5E5A,color:#2C2C2A;
    classDef bronze fill:#FAECE7,stroke:#993C1D,color:#4A1B0C;
    classDef dq fill:#FBEAF0,stroke:#993556,color:#4B1528;
    classDef silver fill:#E6F1FB,stroke:#185FA5,color:#042C53;
    classDef gold fill:#FAEEDA,stroke:#854F0B,color:#412402;
    classDef out fill:#F1EFE8,stroke:#5F5E5A,color:#2C2C2A,stroke-dasharray: 3 3;

    class A,B land
    class C bronze
    class D dq
    class E silver
    class F gold
    class G out
```

**Legend:** gray = ingestion/landing · coral = bronze (raw Delta) · pink = data quality gate · blue = silver (cleaned/conformed) · amber = gold (star schema, BI-ready).

Each notebook loads the previous layer's notebook using Databricks' `%run` command, so running the final notebook (`04_Gold_Layer`) triggers the entire pipeline end-to-end. In production this chain is scheduled and executed as a single multi-task **Databricks Job**, orchestrating every stage above under one Unity Catalog (`olist_catalog`).

---

## Tech Stack

| Component            | Tool / Service                          |
|-----------------------|------------------------------------------|
| Compute engine        | Databricks (PySpark, Spark SQL)          |
| Storage format         | Delta Lake                              |
| Data governance        | Unity Catalog (catalogs, schemas, volumes) |
| Orchestration          | Databricks Jobs (notebook task chaining) |
| Source data            | CSV files landed in a Unity Catalog Volume |

---

## Dataset

The pipeline processes the **[Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)**, consisting of 9 raw CSV files:

- `olist_customers_dataset.csv`
- `olist_orders_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_geolocation_dataset.csv`
- `product_category_name_translation.csv`

---

## Repository / Notebook Structure

```
olist-lakehouse/
├── 00_setup/
│   └── Settingup.py           # Creates catalog, schemas (bronze/silver/gold/raw), and volumes
├── 01_Ingestion/
│   └── Ingestion.py           # Reads all 9 raw CSVs into DataFrames
├── 02_bronze/
│   └── Bronze_Layer.py        # Persists raw DataFrames as Delta tables (Bronze), verifies row counts
├── 05_Data_quality/
│   └── Data_Quality.py        # Runs data quality checks against the Bronze layer
├── 03_silver/
│   └── 03_Silver_Layer.py     # Cleans, deduplicates, casts types, conforms schema (Silver)
└── 04_gold/
    └── 04_Gold_Layer.py       # Builds dimension & fact tables (Gold / star schema)
```

> Note: folder numbering reflects the conceptual pipeline order (Setup → Ingestion → Bronze → Silver → Gold). The `Data_Quality` notebook is chained *between* Bronze and Silver, so quality checks run against raw Bronze data before cleaning happens in Silver.

---

## Pipeline Details

### 1. Setup (`Settingup.py`)
Creates the Unity Catalog objects used across the pipeline:
- Catalog: `olist_catalog`
- Schemas: `bronze`, `silver`, `gold`, `raw`
- Volumes: `raw.raw_files` (landing zone for source CSVs), `gold.data_quality_summary`

### 2. Ingestion (`Ingestion.py`)
Reads all 9 source CSV files from the `raw_files` volume into Spark DataFrames using `inferSchema=True`, with a quick `display()` of each for validation.

### 3. Bronze Layer (`Bronze_Layer.py`)
Writes each ingested DataFrame as a managed Delta table under `olist_catalog.bronze.*`, preserving the raw structure (schema-on-write with `overwriteSchema=true`). Includes a verification step that loops through `SHOW TABLES IN olist_catalog.bronze` and prints row counts for every table.

### 4. Data Quality (`Data_Quality.py`)
Runs a battery of checks against the Bronze tables before they're cleaned:
- **Row counts** per table
- **Null-value analysis** per column, across all tables
- **Duplicate record detection** (total vs. distinct row counts)
- **Primary key checks** (e.g., duplicate `customer_id`, `order_id`)
- **Review score validation** (values outside the expected 1–5 range)
- **Payment/price validation** (negative `payment_value`, negative `price`)
- **Order status distribution**, **customer state distribution**, **top product categories**
- **Column-level completeness scores** (% non-null per column, per table)
- A summary DataFrame of record counts per table, persisted to `olist_catalog.gold.data_quality_summary`

### 5. Silver Layer (`03_silver.py`)
Cleans and conforms each Bronze table:
- Deduplicates all tables (`dropDuplicates()`)
- Casts key columns to correct types (e.g., `payment_value`, `price`, `freight_value` → `double`; zip code prefixes → `int`)
- Parses order timestamp columns into proper `timestamp` types and derives a `purchase_date` column
- Fills missing `product_category_name` with `"unknown"`
- Cleans and validates `review_score` (coerces non-numeric values to `NULL`, filters to the valid 1–5 range)
- Writes conformed tables to `olist_catalog.silver.*`: `customers`, `orders`, `payments`, `products`, `review`, `geolocation`, `items`, `product_category`, `seller`
- Includes a final row-count check across all Silver tables

### 6. Gold Layer (`04_Gold_Layer.py`)
Builds a **star schema** for analytics on top of the Silver layer:

**Dimension tables**
| Table | Grain | Key columns |
|---|---|---|
| `dim_customers` | One row per customer | `customer_id`, `customer_unique_id`, `customer_city`, `customer_state` |
| `dim_seller` | One row per seller | `seller_id`, `seller_city`, `seller_state` |
| `dim_product` | One row per product | `product_id`, `product_category_name`, `product_weight_g`, `product_length_cm`, `product_height_cm`, `product_width_cm` |
| `dim_date` | One row per calendar date present in orders | `date`, `year`, `month`, `day`, `month_name`, `day_name`, `week`, `quarter` |

**Fact table**
| Table | Grain | Key columns |
|---|---|---|
| `fact_orders` | One row per order item | `order_id`, `customer_id`, `seller_id`, `product_id`, `purchase_date`, `price`, `freight_value`, `review_score`, `delivery_days` |

`fact_orders` is built by joining `orders` → `items` → `payments` → `reviews` (left join), then deriving:
- `delivery_days` = `datediff(order_delivered_customer_date, order_purchase_timestamp)`
- `purchase_date` = date-truncated purchase timestamp

All Gold tables are written to `olist_catalog.gold.*` in Delta format with `mode("overwrite")`.

---

## Orchestration

The pipeline is deployed as a **Databricks Job** with the notebooks wired together as sequential tasks (or via the `%run` chaining already embedded in the notebooks):

```
Settingup → Ingestion → Bronze_Layer → Data_Quality → 03_silver → 04_Gold_Layer
```

The job is configured with a **file-arrival trigger** rather than a fixed time schedule: it watches the raw landing location (`/Volumes/olist_catalog/raw/raw_files/`) and automatically fires the full Bronze → Silver → Gold pipeline as soon as a new file matching the expected schema is placed there — so the lakehouse refreshes on new data arrival instead of waiting for a nightly run.

---

## How to Run

1. Upload the 9 source CSVs into `/Volumes/olist_catalog/raw/raw_files/`. This alone kicks off the pipeline — the Databricks Job is set to trigger automatically on new file arrival at that path, matching the expected file schema.
2. Alternatively, run `Settingup.py` once (only needed the first time, to create the catalog, schemas, and volumes) then trigger the job manually or run `04_Gold_Layer.py` directly — its `%run` chain will execute Silver → Data Quality → Bronze → Ingestion in order.
3. Query the Gold tables (`olist_catalog.gold.dim_customers`, `dim_seller`, `dim_product`, `dim_date`, `fact_orders`) from a notebook, SQL warehouse, or BI tool once the run completes.

---

## Known Limitations / Next Steps

- `fact_orders` currently writes the full joined DataFrame rather than the trimmed `fact_order` selection — worth reconciling column sets before production use.
- Table naming is inconsistent between layers in a couple of spots (`reviews` vs. `review`, `sellers` vs. `seller`) — a naming convention cleanup would simplify downstream queries.
- All writes use `mode("overwrite")`; a future iteration could move to incremental/merge-based loads (SCD Type 2 for dimensions, watermark-based incremental fact loads) instead of full refreshes.
- Data quality checks currently print/display results rather than failing the pipeline on violations — could be extended into automated data quality gates.

---

## Author

Built as a personal data engineering project to demonstrate a production-style Databricks lakehouse pipeline (Bronze/Silver/Gold), Delta Lake table management, data quality validation, and dimensional (star schema) modeling.
