# Contoso PoC - Metadata-Driven Ingestion Framework

## What is this?

A working PoC of a metadata-driven data ingestion framework built with PySpark and Delta Lake.
It demonstrates how a single reusable engine can ingest hundreds of data sources by reading
their definitions from a central metadata registry (Source System), without writing custom code
per source.

Architecture (as per assignment):

```
Source System → Azure Databricks/ADF → Raw Zone (ADLS) → Azure Databricks/ADF → Data Hub (Delta Lake)
```

## How to run

1. **Double-click `start_application.bat`**
2. Wait ~20 seconds for Spark to initialize (you will see "Ready!" in the console)
3. Open **http://localhost:5000** in your browser
4. The server runs **indefinitely** until you close the console window or press `Ctrl+C`

On first run, the script will automatically install the required Python packages.

## Prerequisites

- **Python 3.10+** (with pip) - https://www.python.org/downloads/
- **Java 17** (OpenJDK) - `winget install Microsoft.OpenJDK.17`
- **Hadoop winutils** - `C:\hadoop\bin\winutils.exe` (required for PySpark on Windows)

## Project structure

```
contoso-poc/
├── README.md                              # This file
├── start_application.bat                  # Double-click to start the application
└── src/
    ├── app.py                             # Flask web app (orchestrator)
    ├── requirements.txt                   # Python dependencies
    ├── metadata/
    │   └── sources.json                   # Source System - metadata registry
    ├── notebooks/
    │   ├── 01_extract_to_raw.py           # PySpark: extract sources → Raw Zone
    │   └── 02_raw_to_datahub.py           # PySpark: Raw Zone → Data Hub (Delta)
    ├── sample_data/
    │   ├── customers.csv                  # Sample: CRM customers
    │   ├── sales.csv                      # Sample: ERP transactions
    │   ├── products.json                  # Sample: product catalog (JSON API)
    │   └── olap_cube_revenue.csv          # Sample: OLAP cube export (simulated SSAS)
    ├── data_lake/
    │   ├── raw/                           # Raw Zone (simulates ADLS Gen2)
    │   └── datahub/                       # Data Hub (Delta Lake format)
    └── templates/
        └── index.html                     # Web UI

```

## PoC vs Production mapping

| This PoC (local)               | Production (Azure)                        |
|--------------------------------|-------------------------------------------|
| `metadata/sources.json`        | SQL table / Databricks Unity Catalog      |
| `notebooks/*.py`               | Databricks Notebooks (PySpark)            |
| `data_lake/raw/`               | Azure Data Lake Storage Gen2              |
| `data_lake/datahub/` (Delta)   | Delta Lake on ADLS Gen2                   |
| Flask web app                  | Azure Data Factory (orchestration)        |
| CSV simulating OLAP cube       | pyadomd + MDX queries against SSAS        |
