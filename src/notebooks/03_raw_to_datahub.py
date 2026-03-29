# Databricks Notebook: 02_raw_to_datahub.py
# Simulates: Raw Zone -> Azure Databricks (ADF) -> Data Hub (Delta Lake)
#
# This notebook reads data from the Raw Zone and writes it to the Data Hub
# in Delta Lake format, adding ingestion metadata columns.
# In production, this would run as a Databricks notebook orchestrated by ADF.

import json
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp

def run(spark, base_dir, log_fn):
    """Transform Raw Zone data to Delta Lake in Data Hub."""

    metadata_path = os.path.join(base_dir, "metadata", "sources.json")
    with open(metadata_path) as f:
        metadata = json.load(f)

    raw_zone = os.path.join(base_dir, "data_lake", "raw")
    datahub_zone = os.path.join(base_dir, "data_lake", "datahub")
    results = []

    for src in metadata["sources"]:
        if not src.get("active", True):
            continue

        source_name = src["source_name"]
        source_type = src["source_type"]
        target = src["target_table"]
        raw_path = os.path.join(raw_zone, target)

        if not os.path.exists(raw_path):
            log_fn(source_name, "Transform", "SKIP", f"No raw data found for {target}")
            continue

        log_fn(source_name, "Transform", "START", f"Reading from raw/{target}/")

        try:
            # Find the most recent raw file
            files = sorted(os.listdir(raw_path))
            if not files:
                log_fn(source_name, "Transform", "SKIP", "No files in raw folder")
                continue

            latest_file = os.path.join(raw_path, files[-1])

            # Read from Raw Zone
            if latest_file.endswith(".json"):
                df = spark.read.option("multiline", "true").json(latest_file)
            else:
                df = spark.read.option("header", "true").option("inferSchema", "true").csv(latest_file)

            row_count = df.count()
            log_fn(source_name, "Transform", "OK", f"Read {row_count} rows from raw/{target}/{files[-1]}")

            # Add ingestion metadata columns
            df = df.withColumn("_ingested_at", lit(datetime.now().isoformat()))
            df = df.withColumn("_source_id", lit(src["source_id"]))

            # Write to Data Hub as Delta Lake format
            delta_path = os.path.join(datahub_zone, target)
            df.write.format("delta").mode("overwrite").save(delta_path)

            log_fn(source_name, "Data Hub (Delta)", "OK", f"{row_count} rows written as Delta to datahub/{target}/")
            results.append({"source": source_name, "target": target, "rows": row_count, "status": "OK"})

        except Exception as e:
            log_fn(source_name, "Transform", "ERROR", str(e))
            results.append({"source": source_name, "status": "ERROR", "error": str(e)})

    return results
