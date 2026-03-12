import pymysql
import pandas as pd
from datetime import datetime, timezone
from pymysql.converters import conversions
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs
from sqlalchemy import create_engine
import threading
import time
import os
from dotenv import load_dotenv

# Load environment variables for local development
load_dotenv() 

# Mapping MySQL types to PyArrow types
type_map = {
    "int": pa.int64(), 
    "double": pa.float64(), 
    "timestamp": pa.timestamp("us", tz="UTC"), 
    "varchar": pa.string(),
    "date": pa.date32()
}

# Configuration for each table: partitions and deduplication keys
TABLE_CONFIG = {
    "orders": {
        "partition_keys": ["year", "month"],
        "partition_from_column": "order_date",
        "deduplicate_key": "id",
    },
    "order_details": {
        "partition_keys": [],
        "partition_from_column": None,
        "deduplicate_key": "id",
    },
    "inventory_products": {
        "partition_keys": ["center_id"],
        "partition_from_column": "center_id",
        "deduplicate_key": "id",
    },
    "users": {
        "partition_keys": [],
        "partition_from_column": None,
        "deduplicate_key": "id",
    },
    "products": {
        "partition_keys": [],
        "partition_from_column": None,
        "deduplicate_key": "id",
    },
    "centers": {
        "partition_keys": [],
        "partition_from_column": None,
        "deduplicate_key": "id",
    }
}

def connect_to_mysql(server, username, password, database):
    """Establishes connection to MySQL for logging purposes."""
    return pymysql.connect(
        host=server,
        user=username,
        password=password,
        database=database,
        conv=conversions,
        autocommit=True
    )

def connect_to_S3(aws_access_key, aws_secret_key, region_name):
    """Establishes connection to AWS S3."""
    return s3fs.S3FileSystem(key=aws_access_key, secret=aws_secret_key)

def get_last_run_time(cursor):
    """Retrieves the timestamp of the last successful ETL job."""
    cursor.execute("SELECT last_job_run FROM job_runs ORDER BY id DESC LIMIT 1")
    row = cursor.fetchone()
    if row and row[0]:
        return row[0]
    return "2000-01-01 00:00:00"

def log_last_run(cursor, conn, current_time):
    """Updates the last run timestamp in the tracking table."""
    sql = "INSERT INTO job_runs (id, last_job_run) VALUES (1, %s) ON DUPLICATE KEY UPDATE last_job_run = %s"
    cursor.execute(sql, (current_time, current_time))
    conn.commit()

def upsert_partitioned_data(engine, server, username, password, database, last_run_time, current_utc_time, fs, bucket, prefix, table_name):
    """Core logic to Extract from MySQL, Transform (Deduplicate/Partition), and Load to S3."""
    try:
        print(f"[{table_name}] Starting ingestion...")
        
        # 1. Extract: Fetch incremental data using updated_at column
        query = f"SELECT * FROM {table_name} WHERE updated_at BETWEEN '{last_run_time}' AND '{current_utc_time}'"
        new_df = pd.read_sql(query, engine)

        if new_df.empty:
            print(f"[{table_name}] No new data to process.")
            return

        config = TABLE_CONFIG.get(table_name)
        
        # 2. Transform: Add partitioning columns if required
        if config["partition_from_column"]:
            new_df[config["partition_from_column"]] = pd.to_datetime(new_df[config["partition_from_column"]])
            if "year" in config["partition_keys"]:
                new_df["year"] = new_df[config["partition_from_column"]].dt.year
            if "month" in config["partition_keys"]:
                new_df["month"] = new_df[config["partition_from_column"]].dt.month

        s3_path = f"{bucket}/{prefix}/{table_name}"
        
        # 3. Transform: Merge new data with existing S3 data (Deduplication/Upsert)
        try:
            existing_df = pd.read_parquet(f"s3://{s3_path}", filesystem=fs)
            combined_df = pd.concat([existing_df, new_df], ignore_index=True)
            combined_df = combined_df.sort_values('updated_at', ascending=False)
            combined_df = combined_df.drop_duplicates(subset=[config["deduplicate_key"]], keep='first')
        except Exception:
            print(f"[{table_name}] No existing data in S3. Creating new dataset.")
            combined_df = new_df

        # 4. Load: Write back to S3 in Parquet format with partitioning
        table = pa.Table.from_pandas(combined_df, preserve_index=False)
        pq.write_to_dataset(
            table,
            root_path=f"s3://{s3_path}",
            partition_cols=config["partition_keys"],
            filesystem=fs,
            existing_data_behavior='overwrite_or_ignore'
        )
        print(f"[{table_name}] Success: {len(new_df)} rows processed.")

    except Exception as e:
        print(f"[{table_name}] Error occurred: {e}")

if __name__ == "__main__":
    # Start time measurement
    start_time = time.time()
    start_datetime = datetime.now(timezone.utc)
    
    # Load credentials from environment
    server = os.getenv("SERVER")
    username = os.getenv("USER_NAME")
    password = os.getenv("PASSWORD")
    database = os.getenv("DATABASE")
    aws_access_key = os.getenv("AWS_ACCESS_KEY")
    aws_secret_key = os.getenv("AWS_SECRET_KEY")
    region_name = os.getenv("REGION_NAME")
    bucket = os.getenv("BUCKET")
    prefix = os.getenv("PREFIX")

    print(f"\n{'='*60}")
    print(f"ETL PIPELINE (THREADING MODE) STARTED AT: {start_datetime}")
    print(f"{'='*60}\n")

    # Initialize Engine and Filesystem
    DB_URI = f"mysql+pymysql://{username}:{password}@{server}/{database}"
    engine = create_engine(DB_URI, pool_pre_ping=True)
    fs = connect_to_S3(aws_access_key, aws_secret_key, region_name)

    # Fetch last job execution time
    conn = connect_to_mysql(server, username, password, database)
    cursor = conn.cursor()
    current_utc_time = datetime.now(timezone.utc)
    last_run_time = get_last_run_time(cursor)

    tables = list(TABLE_CONFIG.keys())

    # Parallel processing using threads
    threads = []
    for table_name in tables:
        t = threading.Thread(
            target=upsert_partitioned_data,
            args=(engine, server, username, password, database, 
                last_run_time, current_utc_time, fs, bucket, 
                prefix, table_name)
        )
        threads.append(t)
        t.start()

    # Wait for all threads to finish
    for t in threads:
        t.join()

    # Log successful execution and cleanup
    try:
        log_last_run(cursor, conn, current_utc_time)
    except Exception as e:
        print(f"\nLog update failed: {e}")
    finally:
        cursor.close()
        conn.close()

    # End time measurement and display summary
    end_time = time.time()
    total_duration = end_time - start_time
    
    print(f"\n{'='*60}")
    print(f"EXECUTION SUMMARY")
    print(f"{'='*60}")
    print(f"Total Duration:    {total_duration:.2f} seconds")
    print(f"Tables Processed:  {len(tables)}")
    print(f"Status:            Completed")
    print(f"{'='*60}\n")