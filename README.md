# E-Commerce Data Pipeline

An end-to-end ELT data pipeline for e-commerce sales analytics. Raw transactional CSV data is loaded into **Snowflake**, transformed into a **star schema** data warehouse, and visualized through a **Power BI** dashboard that updates incrementally as new data arrives. The entire flow is orchestrated by **Apache Airflow**.

---

## Architecture Overview

```
CSV Data (Batches)
      │
      ▼
Apache Airflow DAG
  ├── TRUNCATE raw tables
  ├── PUT CSVs → Snowflake stage
  ├── COPY INTO raw schema
  └── MERGE → dwh schema (star schema)
                    │
                    ▼
              Power BI Dashboard
           (Incremental Refresh)
```

**Flow:** Drop new CSVs → Trigger DAG → Raw tables load → Dimensions & fact upserted → Dashboard refreshes automatically.

---

## Tech Stack

| Component      | Technology              |
|----------------|-------------------------|
| Data Warehouse | Snowflake               |
| Orchestration  | Apache Airflow          |
| Visualization  | Power BI                |
| Data Generation| Python (Faker, pandas)  |

---

## Repository Structure

```
ecommerce-data-pipeline/
├── Code/
│   ├── snowflake.sql            # Full DDL + MERGE statements + analytical queries
│   ├── ecom_full_refresh_dag.py # Airflow DAG definition
│   ├── data_gen.py              # Clean synthetic data generator (Faker)
│   ├── data_unclean_gen.py      # Dirty data generator (nulls, errors) for testing
│   └── new_data.py              # Incremental data generator (appends new orders)
├── Data/
│   ├── Batch1/                  # Initial load CSVs (13 tables)
│   ├── Batch2/                  # Second batch for incremental refresh
│   └── Batch3/                  # Third batch for incremental refresh
├── DWH Star Schema.png          # Star schema diagram
├── er_diagram.png               # Source ER diagram
└── README.md
```

---

## Data Model

### Star Schema (dwh schema)

![Star Schema](DWH%20Star%20Schema.png)

#### Fact Table

| Table             | Description                                      |
|-------------------|--------------------------------------------------|
| `fact_order_item` | One row per order line item. Grain: order × product |

**Measures:** `quantity`, `unit_price`, `extended_price` (quantity × unit_price)

#### Dimension Tables

| Table              | Description                                          |
|--------------------|------------------------------------------------------|
| `dim_product`      | Product details + category (denormalized)            |
| `dim_customer`     | Customer info + default shipping address             |
| `dim_shipper`      | Shipper name, phone, tracking URL                    |
| `dim_order_status` | Order statuses (Pending, Processing, Shipped, etc.)  |
| `dim_date`         | Date dimension with date_key (YYYYMMDD integer)      |

### Raw Schema (raw schema)

Landing tables that mirror the source CSVs exactly:

`orders`, `order_items`, `products`, `product_categories`, `categories`, `customers`, `addresses`, `shippers`, `order_statuses`, `reviews`, `inventory`, `customer_wishlist`, `payments`

---

## Source ER Diagram

![ER Diagram](er_diagram.png)

---

## Airflow DAG — `load_raw_all_sequence`

**File:** `Code/ecom_full_refresh_dag.py`

The DAG runs sequentially (no parallelism) to maintain referential integrity:

1. **For each of the 13 raw tables:**
   - `TRUNCATE` existing raw data
   - `PUT` CSV file to Snowflake user stage (`@~/`)
   - `COPY INTO` raw table (lenient parsing — errors skipped, not failed)

2. **Dimension upserts (MERGE — insert-only, no updates):**
   - `merge_dim_product` — joins `products`, `product_categories`, `categories`
   - `merge_dim_customer` — joins `customers`, `addresses` (default address only)
   - `merge_dim_shipper`
   - `merge_dim_order_status`

3. **Fact upsert:**
   - `merge_fact_order_item` — joins raw orders/items with all four dimensions

**Trigger:** Manual (`schedule_interval=None`). Run when new CSV batches are dropped.

---

## Data Generation Scripts

| Script                | Purpose                                                   |
|-----------------------|-----------------------------------------------------------|
| `data_gen.py`         | Generates clean synthetic data using Faker (initial load) |
| `data_unclean_gen.py` | Generates intentionally dirty data (nulls, type errors)   |
| `new_data.py`         | Appends incremental orders/items/payments to existing CSVs|

### Scale (initial dataset)
- 5,000 customers
- 20,000 products
- 500 shippers
- 3,000 addresses

Run `new_data.py` to generate 3,500 new orders per batch for incremental refresh testing.

---

## Setup & Usage

### Prerequisites

- Snowflake account (free trial works)
- Apache Airflow with `apache-airflow-providers-snowflake` installed
- Python 3.8+ with `pandas`, `numpy`, `faker`
- Power BI Desktop (Windows)

### 1. Snowflake Setup

Run `Code/snowflake.sql` in Snowflake to:
- Create the `ecommerce_dwh` database
- Create `raw` and `dwh` schemas
- Create all raw tables, dimension tables, and fact table
- Create the `dim_date` table and populate it

### 2. Airflow Setup

```bash
# Install Snowflake provider
pip install apache-airflow-providers-snowflake

# Copy DAG to your Airflow dags folder
cp Code/ecom_full_refresh_dag.py ~/airflow/dags/
```

Configure a Snowflake connection in Airflow UI:
- **Conn Id:** `snowflake_conn`
- **Conn Type:** Snowflake
- Fill in your account, warehouse, database (`ecommerce_dwh`), schema (`raw`), login, and password.

Place CSV files in the directory your Airflow worker can access at `/data/` (or update the PUT path in the DAG).

### 3. Load Initial Data

1. Copy `Data/Batch1/` CSVs to your data directory
2. Trigger the `load_raw_all_sequence` DAG from the Airflow UI
3. Verify row counts in Snowflake

### 4. Incremental Refresh

1. Copy `Data/Batch2/` or `Data/Batch3/` CSVs (or generate new ones with `new_data.py`)
2. Re-trigger the DAG — dimensions and fact will be upserted (no duplicates)

### 5. Power BI

1. Connect Power BI Desktop to Snowflake (`dwh` schema)
2. Import `fact_order_item` and all dimension tables
3. Set up relationships on surrogate keys
4. Configure **Incremental Refresh** on `fact_order_item` using `order_date_key`
5. Each time the DAG runs, refresh the Power BI dataset

---

## Sample Analytical Queries

These are included at the bottom of `snowflake.sql`:

```sql
-- Revenue by day (first 60 days)
SELECT dd.actual_date, SUM(fi.extended_price) AS total_revenue, SUM(fi.quantity) AS total_units
FROM dwh.fact_order_item fi
JOIN dwh.dim_date dd ON fi.order_date_key = dd.date_key
GROUP BY 1 ORDER BY 1 LIMIT 60;

-- Top 10 products by revenue
SELECT dp.name AS product_name, SUM(fi.extended_price) AS revenue
FROM dwh.fact_order_item fi
JOIN dwh.dim_product dp ON fi.product_key = dp.product_key
GROUP BY 1 ORDER BY 2 DESC LIMIT 10;

-- New vs returning customers
WITH first_order AS (
    SELECT customer_key, MIN(order_date_key) AS first_order_date
    FROM dwh.fact_order_item GROUP BY 1
)
SELECT
    CASE WHEN fi.order_date_key = fo.first_order_date THEN 'New' ELSE 'Returning' END AS customer_type,
    COUNT(DISTINCT fi.customer_key) AS customer_count
FROM dwh.fact_order_item fi
JOIN first_order fo ON fi.customer_key = fo.customer_key
GROUP BY 1;
```
