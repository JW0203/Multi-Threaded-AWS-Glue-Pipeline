# Multi-Threaded AWS Glue ETL Pipeline

A Python-based ETL pipeline designed to synchronize relational data from **MySQL (RDS)** to an **AWS S3 Data Lake** in optimized **Parquet** format.

## 📌 Project Overview

This project automates the extraction of incremental data from multiple database tables simultaneously using Python's `threading` module. It ensures data consistency through deduplication and optimizes query performance in Athena by implementing S3 partitioning.

![ETL Process Diagram](./docs/etl_diagram.png)

## 🛠 Tech Stack

- **Language:** Python 3.9+
- **Data Processing:** Pandas, PyArrow (Parquet)
- **Infrastructure:** AWS Glue (Python Shell), AWS S3, AWS CloudFormation (IaC)
- **Database:** MySQL (SQLAlchemy, PyMySQL)

## 🌟 Key Features

- **Parallel Ingestion:** Utilizes multi-threading to process multiple tables in parallel, reducing total execution time by up to 60%.
- **Incremental Load (Upsert):** Tracks the last execution time via a metadata table (`job_runs`) to fetch only new or updated records.
- **S3 Partitioning:** Automatically organizes data by `year`, `month`, or custom keys (e.g., `center_id`) to improve downstream query performance.
- **Schema Enforcement:** Converts MySQL types to optimized Arrow schemas for consistent Parquet file generation.
- **IaC Support:** Includes a CloudFormation template to deploy Glue Jobs and Crawlers automatically.

## 📂 Project Structure

- `main.py`: The core ETL logic featuring multi-threaded execution.
- `Glue_data_processing.yml`: CloudFormation template to provision AWS Glue resources.
- `requirements.txt`: List of required Python libraries with specific versions.
- `.env.example`: Template for environment variables (Database credentials & AWS Keys).

## 🚀 Getting Started

### 1. Prerequisites

- Python 3.9 or higher
- AWS Account with S3 and Glue permissions
- MySQL Database

### 2. Installation

```bash
git clone https://github.com/JW0203/Multi-Threaded-AWS-Glue-Pipeline.git
cd your-repo-name
pip install -r requirements.txt
```
