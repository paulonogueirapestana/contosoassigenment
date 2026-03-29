# Databricks Notebook: 01_source_system.py
# Reads and validates the Source System metadata registry.
# In production, this would read from a SQL table or Unity Catalog.

import json
import os

def run(spark, base_dir, log_fn):
    """Read and validate the Source System metadata."""

    metadata_path = os.path.join(base_dir, "metadata", "sources.json")
    with open(metadata_path) as f:
        metadata = json.load(f)

    results = []
    for src in metadata["sources"]:
        if not src.get("active", True):
            continue

        source_path = os.path.join(base_dir, src["connection"]["path"])
        exists = os.path.exists(source_path)

        results.append({
            "source": src["source_name"],
            "type": src["source_type"],
            "path": src["connection"]["path"],
            "file_exists": exists,
            "rows": 0,
            "status": "OK" if exists else "ERROR",
            "error": None if exists else f"File not found: {src['connection']['path']}",
        })

    return results
