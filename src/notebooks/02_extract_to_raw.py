# Databricks Notebook: 01_extract_to_raw.py
# Simulates: Source System -> Azure Databricks (ADF) -> Raw Zone (ADLS Gen2)
#
# This notebook reads the Source System metadata, extracts data from each
# active source, and lands it as-is in the Raw Zone.
# In production, this would run as a Databricks notebook orchestrated by ADF.

import json
import os
from datetime import datetime
from pyspark.sql import SparkSession

def run(spark, base_dir, log_fn):
    """Extract all active sources to Raw Zone."""

    # Read Source System metadata
    metadata_path = os.path.join(base_dir, "metadata", "sources.json")
    with open(metadata_path) as f:
        metadata = json.load(f)

    raw_zone = os.path.join(base_dir, "data_lake", "raw")
    results = []

    for src in metadata["sources"]:
        if not src.get("active", True):
            continue

        source_name = src["source_name"]
        source_type = src["source_type"]
        source_path = os.path.join(base_dir, src["connection"]["path"])
        target = src["target_table"]
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")

        log_fn(source_name, "Extract", "START", f"Reading from {source_type}: {src['connection']['path']}")

        try:
            # Read source based on type
            if source_type == "csv":
                df = spark.read.option("header", "true").option("inferSchema", "true").csv(source_path)
            elif source_type == "json":
                df = spark.read.option("multiline", "true").json(source_path)
            elif source_type == "olap_cube":
                # In production: use pyadomd + MDX query against SSAS Analysis Services
                # PoC: read flattened CSV export of cube dimensions/measures
                df = spark.read.option("header", "true").option("inferSchema", "true").csv(source_path)
            else:
                log_fn(source_name, "Extract", "ERROR", f"Unknown source type: {source_type}")
                continue

            row_count = df.count()
            log_fn(source_name, "Extract", "OK", f"Extracted {row_count} rows")

            # Write to Raw Zone as-is (preserving original format)
            raw_path = os.path.join(raw_zone, target)
            os.makedirs(raw_path, exist_ok=True)

            if source_type == "json":
                out_file = os.path.join(raw_path, f"{target}_{ts}.json")
                # Save as JSON (single file for PoC simplicity)
                pdf = df.toPandas()
                pdf.to_json(out_file, orient="records", indent=2)
            else:
                out_file = os.path.join(raw_path, f"{target}_{ts}.csv")
                # Save as CSV (single file for PoC simplicity)
                pdf = df.toPandas()
                pdf.to_csv(out_file, index=False)

            log_fn(source_name, "Raw Zone", "OK", f"{row_count} rows saved to raw/{target}/{os.path.basename(out_file)}")
            results.append({"source": source_name, "target": target, "rows": row_count, "status": "OK"})

        except Exception as e:
            log_fn(source_name, "Extract", "ERROR", str(e))
            results.append({"source": source_name, "status": "ERROR", "error": str(e)})

    return results
