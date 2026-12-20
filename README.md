# RetailPulse – E-Commerce Data Engineering & Analytics

A batch data engineering project built using **Python, Apache PySpark, Parquet, and Streamlit** to transform raw e-commerce data into structured analytical datasets and business insights.

## Project Overview

RetailPulse processes the Brazilian E-Commerce Public Dataset by Olist through a distributed data processing pipeline based on the **Medallion Architecture (Bronze, Silver, and Gold)**.

The project focuses on transforming raw transactional data into analytics-ready datasets and presenting business insights through an interactive dashboard.

## Problem Statement

E-commerce businesses generate large volumes of transactional data across customers, orders, products, payments, and sellers.

Analyzing these datasets independently makes it difficult to understand sales performance, customer purchasing behaviour, product performance, and seller operations.

RetailPulse addresses this by building a structured data pipeline that:

- Ingests multiple raw e-commerce CSV datasets.
- Cleans and transforms data using PySpark.
- Organizes data into Bronze, Silver, and Gold layers.
- Generates business-oriented analytical datasets.
- Presents key performance indicators and insights through an interactive dashboard.

## Architecture

**Medallion Architecture**

```text
              Olist Raw CSV Datasets
                       |
                       v
              +------------------+
              |  BRONZE LAYER    |
              | Raw Data         |
              | CSV -> Parquet   |
              +------------------+
                       |
                       v
              +------------------+
              |  SILVER LAYER    |
              | Data Cleaning    |
              | Deduplication    |
              | Type Conversion  |
              | Validation       |
              +------------------+
                       |
                       v
              +------------------+
              |   GOLD LAYER     |
              | Business         |
              | Aggregations     |
              | Analytics Tables |
              +------------------+
                       |
                       v
              +------------------+
              | STREAMLIT        |
              | ANALYTICS        |
              | DASHBOARD        |
              +------------------+
```

### Bronze Layer – Data Ingestion

- Reads the original Olist CSV datasets using PySpark.
- Uses schema inference and header-based CSV reading.
- Converts the raw datasets into Parquet format.
- Stores the ingested datasets under `data/bronze/`.

### Silver Layer – Data Transformation

- Removes duplicate records.
- Converts relevant timestamp columns into appropriate data types.
- Filters records with missing essential identifiers.
- Stores cleaned and transformed datasets in Parquet format under `data/silver/`.

### Gold Layer – Business Analytics

Creates four analytical datasets:

| Dataset | Description |
|---|---|
| Sales Analytics | Monthly orders, item revenue, freight revenue, payment totals and average item revenue |
| Customer Analytics | Customer spending, order frequency and average order value |
| Product Analytics | Product-level sales, units sold and revenue |
| Seller Analytics | Seller performance, sales and delivery-time variance |

The Gold datasets are stored in Parquet format under `data/gold/`.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Core programming language |
| Apache PySpark 3.5.1 | Distributed data processing |
| Apache Spark | Batch processing engine |
| Pandas | Dashboard data handling |
| Parquet | Columnar data storage |
| Streamlit | Interactive dashboard |
| Plotly | Data visualization |
| SQLAlchemy | Database connectivity library |
| Git & GitHub | Version control |

## Dataset

**Brazilian E-Commerce Public Dataset by Olist**

Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

The dataset contains approximately 100,000 orders from Brazilian e-commerce marketplaces between 2016 and 2018.

It includes information about:

- Customers
- Orders
- Order items
- Payments
- Reviews
- Products
- Sellers
- Geolocation
- Product category translations

The original CSV files are maintained locally and are not included in this repository because of their size.

## Dashboard Features

The Streamlit dashboard provides:

- Total item revenue
- Total orders
- Average order value
- Unique customers
![RevenueReport](assets/RevenueReport.png)
- Monthly revenue trends
![Monthly Revenue Report](assets/Monthly_Report.png)
- Top products by revenue
![ProductPerformance](assets/Product_perf.png)
- Customer spending analysis
- Customer distribution by state
![Customer Analysis](assets/cust_analysis.png)
- Seller performance analysis
![SellerPerformace](assets/Seller_Perf.png)
- Interactive month filtering
![Interactive Month Filter](assets/Montly_Filter.png)
- Downloadable business reports in CSV format
![Download reports](assets/Download_Reports.png)

## Project Structure

```text
RetailPulse/
│
├── assets/
│   └── RetailPulse Growth Cart.png
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── src/
│   ├── inspect_data.py
│   ├── bronze_ingestion.py
│   ├── silver_transform.py
│   └── gold_analytics.py
│
├── app.py
├── requirements.txt
├── README.md
└── .gitignore
```

*The data directories are generated locally and excluded from Git tracking.*

## Installation and Setup

### Prerequisites

- Python 3.11
- Java 11
- Git
- Apache Spark-compatible PySpark environment

### 1. Clone the repository

```bash
git clone https://github.com/varshithakarpurapu/RetailPulse.git
cd RetailPulse
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it on Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
python -m pip install -r requirements.txt
```

### 4. Configure the dataset

Download the Olist dataset from Kaggle and extract its CSV files into:

```text
data/raw/
```

### 5. Execute the data pipeline

Run the scripts sequentially from the project root:

```bash
python src/inspect_data.py
python src/bronze_ingestion.py
python src/silver_transform.py
python src/gold_analytics.py
```

### 6. Launch the dashboard

```bash
python -m streamlit run app.py
```

Open the local URL displayed in your terminal, usually:

```text
http://localhost:8501
```

## Future Enhancements

- Data quality monitoring and validation reports.
- Pipeline execution tracking and processing summaries.
- Customer segmentation based on purchasing behaviour.
- Advanced delivery performance analysis.
- Automated pipeline orchestration using Apache Airflow.
- Incremental data processing and improved pipeline reliability.

## Project Status

**Currently implemented:** PySpark-based Bronze, Silver and Gold batch processing pipeline and interactive Streamlit analytics dashboard.

**In progress:** Data Quality Monitoring and Pipeline Execution Summary.

## Author

**Varshitha Karpurapu**

Specialist Programmer L1 | Data Engineering

GitHub: https://github.com/varshithakarpurapu

linkedin: https://www.linkedin.com/in/varshithakarpurapu/

---

*RetailPulse – Transforming raw e-commerce data into actionable business insights.*
