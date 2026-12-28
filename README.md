# 🛒 E-Commerce Clickstream Lakehouse & Analytics Pipeline

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io/)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-1B3139?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/product/unity-catalog)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![SQL](https://img.shields.io/badge/Databricks%20SQL-00758F?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/product/databricks-sql)

Welcome to the **E-Commerce Clickstream Lakehouse** repository! This project is an end-to-end, production-grade Data Engineering platform built on **Databricks** (Serverless Compute & Unity Catalog) to ingest, cleanse, model, and analyze **36.43 million clickstream events** from a multi-category e-commerce store.

By combining incremental **Auto Loader** ingestion, **Medallion Architecture** on **Delta Lake**, **SCD Type 2** historical tracking, **Delta Liquid Clustering**, **Lakeflow Jobs** orchestration, and a native **Databricks AI/BI Executive Dashboard**, this project transforms raw high-volume behavioral logs into a business-ready Star Schema tracking revenue, gross profit, conversion funnels, and Return on Ad Spend (**ROAS**).

---

## 📈 Executive Snapshot (At a Glance)

| Metric | Value | Business Context |
| :--- | :---: | :--- |
| **Total Clickstream Events** | **36.43M** | `34.6M` Views · `1.45M` Add-to-Carts · `380.53K` Purchases |
| **Total Revenue** | **$115.33M** | Across multi-category e-commerce storefront (Nov 2019) |
| **Gross Profit & Margin** | **$38.15M (33%)** | Calculated by joining clickstream sales with product COGS |
| **Blended ROAS** | **6.22x** | Overall return generated per dollar of paid marketing spend |
| **Average Order Value (AOV)** | **$303.08** | Driven heavily by high-ticket electronics (`Apple`, `Samsung`) |
| **View-to-Purchase Conversion** | **1.10%** | `4.19%` View → Cart · `26.24%` Cart → Purchase |

---

## 📊 Dataset & Data Sources

The Lakehouse integrates high-volume external clickstream logs with programmatically generated business dimensions inside **Unity Catalog Managed Volumes** (`landing_zone`):

1. **E-Commerce Clickstream Behavior Data (Parquet — Hugging Face):**
   * **Source:** [Hugging Face — Multi-Category Store Clickstream Dataset (Oct–Nov 2019 Parquet)](https://huggingface.co/datasets/kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019/tree/refs%2Fconvert%2Fparquet)
   * **Content:** Over **36.43M** user interaction events (`view`, `cart`, `purchase`) with timestamps, user sessions, product IDs, hierarchical category codes, brands, and unit prices.
2. **Programmatic Business & Marketing Data (`src/data_generators/`):**
   * Rather than committing static CSV dumps to Git, offline generator scripts dynamically produce realistic **product cost (COGS)**, **dimension attributes**, and **daily category-level marketing spend (`marketing_spend_usd`)** files to simulate multi-source enterprise enrichment for profitability and ROAS analytics.

*(Note: Following Data Engineering best practices, raw multi-gigabyte Parquet files are not stored in this Git repository. Use the Hugging Face link above and the scripts in `src/data_generators/` to reproduce the full Lakehouse.)*

---

## 🏗️ Lakehouse Architecture & Pipeline Design

The platform implements the **Medallion Architecture** governed under **Unity Catalog** (`workspace.bronze`, `workspace.silver`, `workspace.gold`) and orchestrated end-to-end via **Databricks Lakeflow Jobs**. Editable source files for all architecture diagrams are preserved in [`docs/diagrams/`](docs/diagrams/).

### 1. High-Level Medallion Architecture
![Medallion Architecture](docs/images/medallion_architecture.png)

### 2. End-to-End Data Flow & Table Lineage
![Data Flow Diagram](docs/images/data_flow.png)

#### 🥉 Bronze Layer (`src/bronze/`) — Incremental Raw Ingestion
* Captures raw clickstream Parquet files and generated business feeds "as-is" into **Delta Lake** tables to guarantee full auditability and replayability.
* Uses **Databricks Auto Loader (`cloudFiles`)** with **Structured Streaming (`availableNow=True`)** to incrementally discover and ingest new files from the Unity Catalog Volume (`landing_zone`) without reprocessing historical data.
* Appends ingestion metadata columns (source file path, ingestion timestamp) and supports safe schema inference/evolution with checkpoint tracking.

#### 🥈 Silver Layer (`src/silver/`) — Cleansing, Standardization & SCD Type 2
* Transforms raw logs into validated, deduplicated, and queryable enterprise tables.
* **Data Cleansing & Quality Rules:** Filters corrupt or anomalous records (e.g., invalid/non-positive prices, malformed timestamps), normalizes `snake_case` naming, and parses hierarchical dot-delimited category paths into clean levels (`category_l1`, etc.).
* **Null Preservation for Business Integrity:** Maps missing category/brand attributes to explicit `'unknown'` buckets rather than dropping transactions—preventing silent revenue loss.
* **Historical Tracking (SCD Type 2):** Applies Delta Lake **`MERGE INTO`** logic to maintain full historical versions of slowly changing dimension attributes (effective start/end dates and current-record flags).

#### 🥇 Gold Layer (`src/gold/`) — Dimensional Modeling & Executive Marts
* Models analytics-ready tables using the **Kimball Star Schema** methodology optimized for high-concurrency BI workloads.
* **Core Fact Table (`workspace.gold.fact_clickstream_events`):** Grain at the event level, enriched with surrogate/dimension keys, revenue, COGS, and gross profit metrics.
* **Aggregated Executive Mart (`workspace.gold.mart_daily_executive_kpis`):** Pre-aggregated daily category-level mart combining order volumes, `revenue_usd`, `gross_profit_usd`, and `marketing_spend_usd` to power sub-second dashboard queries.

#### 💎 Analytics & BI Layer (`src/analytics/` & `dashboards/`)
* Exposes 5 curated SQL datasets feeding an 11-widget **Databricks AI/BI Executive Dashboard** running on a **Serverless SQL Warehouse**.

### 3. Dimensional Data Model (Star Schema ERD)
![Star Schema Data Model](docs/images/data_model.png)

---

## 📊 Executive BI Dashboard & Key Business Insights

The final **E-Commerce Clickstream Executive Dashboard** is built natively in **Databricks AI/BI Dashboards**. You can inspect the full high-resolution report or import the dashboard directly into your own Databricks Workspace:

* 📄 **[View / Download Full Dashboard Report (PDF)](dashboards/E-Commerce%20Clickstream%20Executive%20Dashboard%202026-12-28%2008_20.pdf)**
* 🧩 **[Importable Databricks Dashboard Definition (`.lvdash.json`)](dashboards/E-Commerce%20Clickstream%20Executive%20Dashboard.lvdash.json)**

### 1. Executive KPI Overview
![Executive KPIs](docs/images/dashboard_kpis.png)

### 2. Daily Trends, Category Spend & Conversion Funnel
![Daily Trends and Conversion Funnel](docs/images/dashboard_trends_funnel.png)

### 3. Top Brands & Category ROAS Breakdown
![Top Brands and ROAS Breakdown](docs/images/dashboard_brands_table.png)

### 🔍 Key Business & Data Quality Findings
1. **Catalog Enrichment Opportunity (`$12.26M` Organic Revenue):** The `unknown` category is the **2nd largest revenue driver** (`100K` orders, `$12.26M` revenue, `34%` gross margin) with **`$0.00` direct ad spend (`Organic`)**. Fixing upstream product metadata tagging unlocks immediate visibility into over **10.6%** of total store revenue.
2. **Heavy Revenue Concentration in Electronics & Top Brands:** The `electronics` category alone accounts for **`$87.76M` (~76.1% of total revenue)** at a **5.55x ROAS**, while just two brands—**Apple (`$55.69M`)** and **Samsung (`$22.82M`)**—drive over **68%** of all revenue.
3. **Conversion Funnel Bottleneck:** While **26.24%** of cart additions convert to purchases, only **4.19%** of product views reach the cart—highlighting product-page UX, pricing transparency, and retargeting as the highest-leverage conversion levers.
4. **Source Data Quality Gap Detected:** Daily revenue trend monitoring immediately surfaced an abrupt drop to **`$0` on Nov 15, 2019**, pinpointing a genuine upstream source-file gap in the raw dataset rather than an actual business outage.

---

## 🚀 Engineering Challenges, Optimizations & Design Decisions

Building a 36M+ row Lakehouse on **Databricks Free Edition (Serverless)** required modern Delta Lake performance engineering and deliberate architectural trade-offs:

### 1. Why Delta Liquid Clustering Instead of Hive Partitioning & `Z-ORDER`?
* **The Problem with Legacy Tuning:** Traditional Hive-style `PARTITION BY` on high-cardinality columns (or granular dates/categories) causes the **small-file problem** and data skew—especially in e-commerce where `electronics` is 100x larger than `kids` or `stationery`. Meanwhile, `Z-ORDER` requires rigid full-partition rewrites during `OPTIMIZE`, does not run incrementally, and forces a full table rewrite whenever query filter patterns change.
* **The Solution:** Adopted **Delta Liquid Clustering (`CLUSTER BY`)** on high-volume Silver and Gold Delta tables.
  * Eliminates over-partitioning and balances file sizes automatically regardless of skewed category distributions.
  * Runs **incrementally** during `OPTIMIZE`—clustering only newly arrived data instead of rewriting the entire table.
  * Allows evolving clustering keys via `ALTER TABLE ... CLUSTER BY` without rewriting historical data as BI query patterns evolve.

### 2. Cost-Effective Incremental Ingestion via Auto Loader (`availableNow=True`)
* **The Problem:** Running a continuous 24/7 streaming cluster is unnecessary and expensive for batch-arriving Parquet drops, whereas full-reload batch reads waste compute by re-scanning millions of previously processed rows.
* **The Solution:** Configured **Databricks Auto Loader (`cloudFiles`)** with `.trigger(availableNow=True)`. This delivers the exact-once guarantees, checkpointing, and automatic new-file discovery of Structured Streaming at the compute cost of a short-lived batch job.

### 3. Preserving Historical Accuracy with SCD Type 2
* **The Problem:** E-commerce product prices and attributes change over time; overwriting dimension records destroys historical profit and margin accuracy for past orders.
* **The Solution:** Implemented **Slowly Changing Dimensions (SCD Type 2)** using Delta Lake ACID **`MERGE INTO`** operations, expiring outdated rows and inserting new active versions with effective timestamps so historical joins remain point-in-time accurate.

### 4. Handling Dirty Upstream Metadata Without Revenue Distortion
* **The Problem:** Over `100K` purchase events arrived with `NULL` category codes in the raw clickstream logs. Naively dropping nulls during Silver cleansing would have erased **`$12.26M` (10.6%)** of real revenue and skewed executive KPIs.
* **The Solution:** Enforced defensive data cleansing in the Silver layer—coalescing missing attributes to `'unknown'` and handling zero-spend denominators safely via `NULLIF(..., 0)` and explicit `'Organic'` ROAS labeling in SQL marts.

### 5. Serverless Governance & Automated Orchestration
* **The Problem:** Unmanaged file paths (`dbfs:/`) break reproducibility, lack lineage, and create fragile notebook dependencies.
* **The Solution:** Standardized all storage under **Unity Catalog** (`workspace` catalog, managed Delta tables, and `landing_zone` Volume) and chained all notebook layers (`Bronze → Silver → Gold → Analytics`) into a single automated **Lakeflow Job DAG**.

---

## 📂 Repository Structure

```text
ecommerce-clickstream-lakehouse-databricks/
├── src/
│   ├── setup/                                                # Unity Catalog schemas, Volumes & environment initialization
│   ├── config/                                               # Centralized paths, catalog/schema & pipeline parameters
│   ├── data_generators/                                      # Synthetic COGS, dimension & marketing spend generators
│   ├── bronze/                                               # Auto Loader incremental ingestion into Bronze Delta tables
│   ├── silver/                                               # Data cleansing, deduplication, Liquid Clustering & SCD Type 2
│   ├── gold/                                                 # Star Schema facts, dimensions & daily executive KPI marts
│   └── analytics/                                            # Analytical SQL queries & validation checks
├── dashboards/
│   ├── E-Commerce Clickstream Executive Dashboard.lvdash.json          # Importable Databricks AI/BI Dashboard definition
│   └── E-Commerce Clickstream Executive Dashboard 2026-12-28 08_20.pdf # Full high-resolution exported dashboard PDF
├── docs/
│   ├── diagrams/                                             # Editable Draw.io source files (.drawio)
│   │   ├── medallion_architecture.drawio
│   │   ├── data_flow.drawio
│   │   └── data_model.drawio
│   └── images/                                               # Architecture diagrams & published dashboard screenshots
│       ├── medallion_architecture.png
│       ├── data_flow.png
│       ├── data_model.png
│       ├── dashboard_kpis.png
│       ├── dashboard_trends_funnel.png
│       └── dashboard_brands_table.png
├── .gitignore
├── LICENSE
└── README.md
```

---

## 🛠️ Technology Stack

* **Cloud Platform:** Databricks (Free Edition / Serverless Compute & Serverless SQL Warehouse)
* **Processing Engine:** Apache Spark (PySpark & Spark SQL)
* **Storage & Lakehouse Format:** Delta Lake (ACID Transactions, Time Travel, `MERGE INTO`, Liquid Clustering)
* **Ingestion:** Databricks Auto Loader (`cloudFiles`) & Structured Streaming (`availableNow`)
* **Governance & Catalog:** Unity Catalog (Managed Tables & Volumes)
* **Orchestration:** Databricks Lakeflow Jobs (Multi-task DAG)
* **Data Modeling:** Medallion Architecture, Kimball Star Schema, SCD Type 2
* **BI & Visualization:** Databricks AI/BI Dashboards
* **Design & Version Control:** Draw.io, Git, GitHub, VS Code

---

## ⚙️ How to Run & Reproduce

1. **Clone into Databricks Git Folders:**
   Import `https://github.com/ahmedsamy284/ecommerce-clickstream-lakehouse-databricks` directly into your Databricks Workspace under **Workspace → Git Folders**.
2. **Initialize Environment:**
   Run the setup notebook in `src/setup/` to create the Unity Catalog schemas (`bronze`, `silver`, `gold`) and the `landing_zone` Volume.
3. **Stage Source Data:**
   * Download the Parquet files from [Hugging Face](https://huggingface.co/datasets/kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019/tree/refs%2Fconvert%2Fparquet) and upload them to the `landing_zone` Volume.
   * Run the scripts in `src/data_generators/` to generate the companion dimension and marketing spend feeds.
4. **Execute the Pipeline:**
   Run the layers sequentially (`src/bronze/` → `src/silver/` → `src/gold/`), or configure a **Lakeflow Job** chaining the notebooks as an automated DAG.
5. **Import the Executive Dashboard:**
   In Databricks **Dashboards**, import `dashboards/E-Commerce Clickstream Executive Dashboard.lvdash.json`, attach your Serverless SQL Warehouse, and click **Publish**.

---

## 🛣️ Project Roadmap & Execution Checklist

### 🔍 1. Requirements & Source Analysis
✅ Profiled 36.43M+ e-commerce clickstream Parquet records from Hugging Face.  
✅ Defined core business KPIs (Revenue, Gross Profit, Margin, Funnel Conversion, AOV, Blended & Category ROAS).  
✅ Designed programmatic generators for product COGS and daily marketing spend enrichment.  

### 📐 2. Architecture & Data Modeling
✅ Designed end-to-end **Medallion Architecture** (`medallion_architecture.drawio`).  
✅ Mapped table lineage and pipeline stages (`data_flow.drawio`).  
✅ Modeled Kimball **Star Schema ERD** (`data_model.drawio`).  

### 🛠️ 3. Workspace & Unity Catalog Setup
✅ Configured Databricks Git Folder synced with GitHub repository.  
✅ Provisioned Unity Catalog schemas (`bronze`, `silver`, `gold`) and `landing_zone` Volume.  
✅ Centralized pipeline parameters and paths in `src/config/`.  

### 🥉 4. Build Bronze Layer (Incremental Ingestion)
✅ Implemented **Auto Loader (`cloudFiles`)** with `availableNow=True` trigger and checkpointing.  
✅ Ingested raw clickstream Parquet and generated business files into Bronze Delta tables.  

### 🥈 5. Build Silver Layer (Cleansing & SCD Type 2)
✅ Standardized schemas, parsed multi-level categories, and filtered anomalous records.  
✅ Preserved uncategorized revenue via explicit `'unknown'` category mapping.  
✅ Implemented **SCD Type 2** history tracking using Delta `MERGE INTO`.  
✅ Applied **Delta Liquid Clustering** for incremental query optimization.  

### 🥇 6. Build Gold Layer & Orchestration
✅ Built `fact_clickstream_events` and Kimball dimension tables.  
✅ Built pre-aggregated `mart_daily_executive_kpis` combining sales, COGS, and ad spend.  
✅ Orchestrated end-to-end Bronze → Silver → Gold execution via **Databricks Lakeflow Jobs**.  

### 💎 7. BI Dashboard & Portfolio Delivery
✅ Built and published 11-widget **Databricks AI/BI Executive Dashboard** across 5 curated SQL datasets.  
✅ Exported importable `.lvdash.json` definition and high-resolution PDF report.  
✅ Documented architecture, engineering optimizations, and business insights in `README.md`.  

---

## 🛡️ License
This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.

---

## 👨‍💻 About Me
Hello, I'm **Ahmed Samy Abdullah Ali**, an Engineering Student specializing in Communications and Electronics, and an aspiring **Data Engineer**.

I focus on modern Lakehouse architectures, dimensional modeling, and building automated, scalable ETL/ELT pipelines. I work with **Databricks, PySpark, Delta Lake, Python, and SQL** to turn high-volume raw data into clean, reliable, analytics-ready systems. This project demonstrates an end-to-end cloud Lakehouse implementation covering incremental ingestion, SCD Type 2, Liquid Clustering, orchestration, and executive BI.

Let's connect and talk about Data! 🚀

[![LinkedIn](https://img.shields.io/badge/LinkedIn-0077B5?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/ahmed-samy-009b38387)
[![GitHub](https://img.shields.io/badge/GitHub-100000?style=for-the-badge&logo=github&logoColor=white)](https://github.com/ahmedsamy284)
[![Email](https://img.shields.io/badge/Email-D14836?style=for-the-badge&logo=gmail&logoColor=white)](mailto:ahmedahmed01026378757@gmail.com)
