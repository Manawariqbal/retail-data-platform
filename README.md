🏪 Retail Data Platform (PySpark + Delta Lake)
An end-to-end retail data engineering platform built using PySpark and Delta Lake, designed with Bronze–Silver–Gold architecture and runnable both locally and on Databricks without code changes.
This project simulates Walmart-scale retail analytics, focusing on data quality, scalability, and business KPIs.
📌 Project Overview
Retail companies process millions of sales transactions daily across stores.
This project builds a production-style data pipeline that:
Ingests raw retail sales data
Cleans and standardizes transactional records
Produces business-ready analytics such as:
Daily store sales
7-day rolling averages
Top products per store
The pipeline follows industry best practices used by companies like Walmart, Amazon, Flipkart.
🧱 Architecture (Bronze → Silver → Gold)
Raw CSV (Kaggle Dataset)
        │
        ▼
┌──────────────────────┐
│  Bronze Layer        │
│  - Schema enforcement│
│  - Raw ingestion     │
│  - Metadata tracking │
└──────────────────────┘
        │
        ▼
┌──────────────────────┐
│  Silver Layer        │
│  - Timestamp parsing │
│  - Deduplication     │
│  - Returns handling  │
│  - Clean schema      │
└──────────────────────┘
        │
        ▼
┌──────────────────────┐
│  Gold Layer          │
│  - Business KPIs     │
│  - Window functions  │
│  - BI-ready tables   │
└──────────────────────┘
🛠️ Tech Stack
Category	Technology
Language	Python
Processing	PySpark
Storage Format	Delta Lake
Local Runtime	Spark + Java 11
Cloud Runtime	Databricks
Version Control	GitHub
Dataset	Online Retail (Kaggle)
📂 Project Structure
retail-data-platform/
│
├── src/
│   ├── ingestion/          # Bronze layer ingestion
│   ├── transformations/    # Silver & Gold logic
│   ├── utils/              # Spark session setup
│   └── config/             # Paths & schemas
│
├── data/                   # Ignored (local only)
│
├── main.py                 # Pipeline orchestrator
├── requirements.txt
├── README.md
└── .gitignore
⚠️ Data files are intentionally not committed to GitHub.
📥 Dataset
Source: Kaggle – Online Retail Dataset
Description: Transaction-level retail sales data including invoices, products, customers, and timestamps.
The dataset naturally contains:
Duplicate records
Missing customer IDs
Returns (negative quantities)
Skewed product distribution
➡️ Perfect for real-world data engineering scenarios.
🔹 Bronze Layer (Ingestion)
Purpose: Reliable raw data storage
Key Features:
Explicit schema enforcement (no inference)
Metadata column (ingestion_ts)
Stored as Delta tables
Append-only design
Why Bronze?
Ensures traceability and replayability of raw data.
🔹 Silver Layer (Cleaning & Standardization)
Purpose: Analytics-ready transactional data
Key Transformations:
Convert timestamps from string → timestamp
Rename raw columns to business-friendly names
Deduplicate using business keys (order_id, product_id)
Handle returns explicitly (flag, not drop)
Replace null customer IDs with UNKNOWN
Derive order_date and total_amount
Why Silver?
Applies business rules and data quality before aggregation.
🔹 Gold Layer (Business Metrics)
Purpose: Decision-ready analytics
📊 Gold Tables
1. Daily Store Sales
Total revenue per store per day
2. 7-Day Rolling Average
Uses window functions
Smooths short-term fluctuations
Captures recent sales trends
3. Top Products per Store
Ranked using window functions
Identifies revenue-driving products
Why Gold?
Gold tables are consumed directly by BI tools and dashboards.
▶️ How to Run Locally
1️⃣ Prerequisites
Python 3.10
Java 11
Conda (recommended)
2️⃣ Setup Environment
conda create -n retail python=3.10
conda activate retail
pip install -r requirements.txt
3️⃣ Set Data Path
export DATA_BASE_PATH=data
4️⃣ Run Pipeline
python main.py
☁️ Run on Databricks
Same codebase
No changes required
Only update:
DATA_BASE_PATH=/dbfs/data
Databricks natively supports Delta Lake.
🧠 Key Data Engineering Concepts Demonstrated
Bronze / Silver / Gold architecture
Schema enforcement
Deduplication using business keys
Window functions (row_number, rolling averages)
Incremental-ready design
Environment-agnostic pipelines
Spark performance awareness
Delta Lake usage (ACID, versioning)

🚀 Future Enhancements
Incremental Gold updates
Data quality checks & SLA monitoring
Partition optimization
Dashboard integration
Airflow orchestration
🙌 Author
Md Manawar Iqbal
Aspiring Data Engineer | PySpark | Databricks | SQL