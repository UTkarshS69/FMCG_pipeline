# FMCG Pipeline

![Animated data flow from S3 through Bronze, Silver and Gold](assets/pipeline.svg)

A **Databricks** data engineering project that brings the data of a child company, **Sports Bar**, into the data model of its parent FMCG company. It uses **PySpark** and **Delta Lake** in a **medallion architecture** (Bronze → Silver → Gold).

## Contents
[Data sources](#data-sources) · [Architecture](#architecture) · [Dimensions](#dimension-processing) · [Orders](#fact-processing) · [Parent model](#parent-tables) · [How to run](#how-to-run) · [Known issues](#known-issues)

## Data sources

All sources are CSV files in the Amazon S3 bucket `sportsbar-us1`.

| Source | Path | Main columns used |
|---|---|---|
| Customers | `customers/customers.csv` | `customer_id`, `customer_name`, `city` |
| Products | `products/products.csv` | `product_id`, `product_name`, `category` |
| Gross price | `gross_price/gross_price.csv` | `product_id`, `month`, `gross_price` |
| Orders | `orders/landing/` | `order_id`, `order_placement_date`, `customer_id`, `product_id`, `order_qty` |

Each load adds file metadata (`file_name`, `file_size`) and a read timestamp. Processed order files are moved from `orders/landing/` to `orders/processed/`.

## Architecture

```mermaid
flowchart LR
  subgraph S3["S3: sportsbar-us1"]
    C[customers.csv]
    P[products.csv]
    G[gross_price.csv]
    O[orders/landing]
  end
  S3 --> B[("Bronze<br/>raw")] --> S[("Silver<br/>cleaned")] --> GC[("Gold child<br/>sb_dim_* / sb_fact_orders")]
  GC -- "Delta MERGE" --> GP[("Gold parent<br/>dim_* / fact_orders")]
  D[dim_date notebook] --> DD[("gold.dim_date")]
```

| Layer | Purpose |
|---|---|
| **Bronze** | Keeps the data as it arrived, plus metadata |
| **Silver** | Deduplicates, fixes and standardizes |
| **Gold** | Business-ready tables, merged into the parent company's tables |

## Dimension processing

```mermaid
flowchart TD
  subgraph Customers
    c1[Drop duplicate customer_id] --> c2[Trim and title-case names] --> c3[Fix city typos and missing cities] --> c4["Build customer = name-city<br/>Add market, platform, channel"] --> c5[("sb_dim_customers → dim_customers")]
  end
  subgraph Products
    p1[Drop duplicate rows] --> p2["Fix case and 'Protien' spelling"] --> p3[Derive division and variant] --> p4["product_code = SHA-256 of product name"] --> p5[("sb_dim_products → dim_products")]
  end
  subgraph Pricing
    g1[Parse mixed date formats] --> g2["Negative → positive<br/>Non-numeric → 0"] --> g3[Join silver.products for product_code] --> g4[("sb_dim_gross_price")] --> g5["Latest non-zero price per product and year"] --> g6[("dim_gross_price")]
  end
```

**Business rules**
- Cities are limited to `Bengaluru`, `Hyderabad` and `New Delhi`. Four missing cities are filled from business-confirmed values.
- Sports Bar customers get `market = India`, `platform = Sports Bar`, `channel = Acquisition`.
- `variant` is the text in brackets in the product name.
- A non-numeric `product_id` becomes `999999`.

| `category` | `division` |
|---|---|
| Energy Bars, Protein Bars | Nutrition Bars |
| Granola & Cereals | Breakfast Foods |
| Recovery Dairy | Dairy & Recovery |
| Healthy Snacks | Healthy Snacks |
| Electrolyte Mix | Hydration & Electrolytes |
| Anything else | Other |

## Fact processing

Order cleaning: remove rows without `order_qty`, set a non-numeric `customer_id` to `99999`, strip weekday names from dates, parse several date formats, drop duplicates, and inner join with products to get `product_code`.

### Full load

```mermaid
sequenceDiagram
  participant L as S3 landing
  participant B as bronze.orders
  participant S as silver.orders
  participant C as gold.sb_fact_orders
  participant P as gold.fact_orders
  L->>B: append CSV files
  L->>L: move files to processed/
  B->>S: clean and join (overwrite)
  S->>C: select gold columns (overwrite)
  C->>P: sum by month, MERGE
```

The parent table is **monthly** and the child table is **daily**, so quantities are summed per month, product and customer before the merge.

### Incremental load (as currently written)

```mermaid
flowchart TD
  L[orders/landing] -->|append| B[("bronze.orders")]
  L -->|overwrite| BS[("bronze.staging_orders")]
  B -->|clean full history| S[("silver.orders and silver.staging_orders")]
  S -->|overwrite| GO[("gold.orders")]
  S -->|affected months| M[Monthly recalculation]
  F[("gold.sb_fact_orders")] --> M
  M -->|MERGE| P[("gold.fact_orders")]
```

The staging tables are dropped at the end of the run.

## Parent tables

These must **already exist**; this repository does not create them.

| Table in `fmcg.gold` | Columns written | Merge key |
|---|---|---|
| `dim_customers` | `customer_code`, `customer`, `market`, `platform`, `channel` | `customer_code` |
| `dim_products` | `product_code`, `division`, `category`, `product`, `variant` | `product_code` |
| `dim_gross_price` | `product_code`, `price_inr`, `year` | `product_code` |
| `fact_orders` | `date`, `product_code`, `customer_code`, `sold_quantity` | `date`, `product_code`, `customer_code` |

`dim_date` is generated monthly from January 2024 to December 2025, with `date_key`, `year`, `month_name`, `month_short_name`, `quarter` and `year_quarter`.

## Repository structure

```text
Consolidated_pipeline/
├── Setup/
│   ├── Project_setup.ipynb            # catalog and schemas
│   ├── Utilities.ipynb                # schema names
│   └── dim_date_table_creation.ipynb
├── Dimension_data_processing/
│   ├── customer_data_processing.ipynb
│   ├── products_data_processing.ipynb
│   └── pricing_data_processing.ipynb
└── Fact_data_processing/
    ├── Full_load_fact.ipynb
    └── Incremental_load_processing.ipynb
Denormalized_Query_FMCG.dbquery.ipynb  # placeholder, currently empty
```

## How to run

1. Import the notebooks into a Databricks workspace with read and write access to your S3 location.
2. Update the `%run` path to `Utilities` and the S3 paths.
3. Create the parent tables listed above.
4. Run in this order:

```mermaid
flowchart LR
  A[Project_setup] --> B[dim_date] --> C[customers] --> D[products] --> E[pricing] --> F[Full load] --> G["Incremental load<br/>(for new files)"]
```

Products must run before pricing and orders, because both use `silver.products`. The widgets `Catalog` and `Data_Source` default to the values used here, but some table names are hardcoded to `fmcg`.

## Known issues
- The incremental load writes to `gold.orders`, but recalculates months from `gold.sb_fact_orders`, so new orders do not reach `fact_orders`.
- Incremental Silver reads all of `bronze.orders` instead of only the staged new rows.
- The price merge matches on `product_code` alone, and can fail when the source has several years per product.
