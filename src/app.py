"""
Contoso PoC - Metadata-Driven Ingestion Framework
Architecture: Source System -> Databricks/ADF -> Raw Zone -> Databricks/ADF -> Data Hub (Delta Lake)
"""
import io, json, shutil, os, importlib.util, webbrowser, threading
from datetime import datetime
from pathlib import Path

import pandas as pd
from flask import Flask, render_template, request, redirect, url_for, send_file, Response, jsonify

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

BASE_DIR = Path(__file__).parent
METADATA_PATH = BASE_DIR / "metadata" / "sources.json"
RAW_ZONE = BASE_DIR / "data_lake" / "raw"
DATAHUB_ZONE = BASE_DIR / "data_lake" / "datahub"
NOTEBOOKS_DIR = BASE_DIR / "notebooks"

app = Flask(__name__)
ingestion_log = []
step_states = {"step1": "pending", "step2": "pending", "step3": "pending"}

_spark = None

def get_spark():
    global _spark
    if _spark is None:
        builder = (SparkSession.builder
            .appName("Contoso PoC")
            .master("local[*]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.driver.memory", "1g")
            .config("spark.ui.enabled", "false")
        )
        _spark = configure_spark_with_delta_pip(builder).getOrCreate()
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def log_entry(step, msg):
    ingestion_log.append({"ts": datetime.now().strftime("%H:%M:%S"), "step": step, "msg": msg})


def load_meta():
    with open(METADATA_PATH) as f:
        return json.load(f)

def save_meta(data):
    with open(METADATA_PATH, "w") as f:
        json.dump(data, f, indent=2)


def _nb_log(source, zone, status, msg):
    pass


def _run_notebook(nb_name):
    nb_path = NOTEBOOKS_DIR / nb_name
    spark = get_spark()
    spec = importlib.util.spec_from_file_location(nb_name.replace(".py",""), nb_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.run(spark, str(BASE_DIR), _nb_log)


STEP_MAP = {
    "01_source_system.py": ("step1", "Step 1"),
    "02_extract_to_raw.py": ("step2", "Step 2"),
    "03_raw_to_datahub.py": ("step3", "Step 3"),
}


@app.route("/")
def index():
    meta = load_meta()

    # Step 1: ok if sources exist and validated
    if len(meta["sources"]) > 0 and step_states["step1"] == "pending":
        pass  # stays pending until explicitly run

    # Raw zone files
    raw_files = []
    if RAW_ZONE.exists():
        for folder in sorted(RAW_ZONE.iterdir()):
            if folder.is_dir():
                for f in sorted(folder.iterdir()):
                    if f.is_file():
                        raw_files.append({"table": folder.name, "file": f.name, "format": f.suffix.replace('.','')})

    # Delta tables
    tables = []
    if DATAHUB_ZONE.exists():
        for d in sorted(DATAHUB_ZONE.iterdir()):
            if d.is_dir() and (d / "_delta_log").exists():
                tables.append({"name": d.name})

    return render_template("index.html",
                           sources=meta["sources"],
                           logs=list(reversed(ingestion_log[-20:])),
                           tables=tables,
                           raw_files=raw_files,
                           step_states=step_states)


@app.route("/run/<notebook_name>", methods=["POST"])
def run_notebook(notebook_name):
    step_key, step_label = STEP_MAP.get(notebook_name, ("step1", "Step ?"))
    try:
        results = _run_notebook(notebook_name)
        ok_count = sum(1 for r in results if r.get("status") == "OK")
        err_count = sum(1 for r in results if r.get("status") == "ERROR")
        total_rows = sum(r.get("rows", 0) for r in results if r.get("status") == "OK")
        step_states[step_key] = "error" if err_count > 0 else "ok"
        msg = f"Ran {notebook_name}: {ok_count} sources OK"
        if total_rows:
            msg += f", {total_rows} total rows"
        if err_count:
            msg += f", {err_count} errors"
        log_entry(step_label, msg)
    except Exception as e:
        step_states[step_key] = "error"
        log_entry(step_label, f"ERROR running {notebook_name}: {e}")
    return redirect(url_for("index"))


@app.route("/run_all", methods=["POST"])
def run_all():
    for nb_name in ["01_source_system.py", "02_extract_to_raw.py", "03_raw_to_datahub.py"]:
        step_key, step_label = STEP_MAP[nb_name]
        try:
            results = _run_notebook(nb_name)
            ok_count = sum(1 for r in results if r.get("status") == "OK")
            err_count = sum(1 for r in results if r.get("status") == "ERROR")
            total_rows = sum(r.get("rows", 0) for r in results if r.get("status") == "OK")
            step_states[step_key] = "error" if err_count > 0 else "ok"
            msg = f"Ran {nb_name}: {ok_count} sources OK"
            if total_rows:
                msg += f", {total_rows} total rows"
            if err_count:
                msg += f", {err_count} errors"
            log_entry(step_label, msg)
        except Exception as e:
            step_states[step_key] = "error"
            log_entry(step_label, f"ERROR: {e}")
    return redirect(url_for("index"))


@app.route("/add_source", methods=["POST"])
def add_source():
    meta = load_meta()
    new_id = f"src_{len(meta['sources'])+1:03d}"
    src = {
        "source_id": new_id,
        "source_name": request.form["name"],
        "source_type": request.form["type"],
        "connection": {"path": request.form["path"]},
        "target_table": request.form["table"],
        "description": request.form.get("desc", ""),
        "active": True,
    }
    meta["sources"].append(src)
    save_meta(meta)
    log_entry("Step 1", f"New source registered: {src['source_name']}")
    return redirect(url_for("index"))


@app.route("/code/<notebook_name>")
def view_code(notebook_name):
    nb_path = NOTEBOOKS_DIR / notebook_name
    if not nb_path.exists():
        return jsonify({"error": "not found"}), 404
    code = nb_path.read_text(encoding="utf-8")
    return jsonify({"name": notebook_name, "path": f"notebooks/{notebook_name}", "code": code})


@app.route("/preview/<table_name>")
def preview_delta(table_name):
    delta_path = str(DATAHUB_ZONE / table_name)
    spark = get_spark()
    try:
        df = spark.read.format("delta").load(delta_path)
        pdf = df.toPandas()
        cols = [c for c in pdf.columns if not c.startswith("_")]
        return jsonify({"table": table_name, "columns": cols,
                        "rows": json.loads(pdf[cols].to_json(orient="records"))})
    except Exception as e:
        return jsonify({"error": str(e)}), 404


@app.route("/download/<source_id>")
def download_source(source_id):
    meta = load_meta()
    src = next((s for s in meta["sources"] if s["source_id"] == source_id), None)
    if not src:
        return "Not found", 404
    return send_file(BASE_DIR / src["connection"]["path"], as_attachment=True)


@app.route("/download_delta/<table_name>")
def download_delta(table_name):
    delta_path = str(DATAHUB_ZONE / table_name)
    spark = get_spark()
    try:
        df = spark.read.format("delta").load(delta_path)
        pdf = df.toPandas()
        buf = io.StringIO()
        pdf.to_csv(buf, index=False)
        return Response(buf.getvalue(), mimetype="text/csv",
                        headers={"Content-Disposition": f"attachment; filename={table_name}_delta.csv"})
    except:
        return "Not found", 404


@app.route("/reset", methods=["POST"])
def reset():
    ingestion_log.clear()
    step_states.update({"step1": "pending", "step2": "pending", "step3": "pending"})
    for zone in [RAW_ZONE, DATAHUB_ZONE]:
        if zone.exists():
            shutil.rmtree(zone)
        zone.mkdir(parents=True, exist_ok=True)
    log_entry("-", "Data lake reset.")
    return redirect(url_for("index"))


if __name__ == "__main__":
    RAW_ZONE.mkdir(parents=True, exist_ok=True)
    DATAHUB_ZONE.mkdir(parents=True, exist_ok=True)
    print("Contoso PoC - starting Spark (~20 seconds)...")
    get_spark()
    print("Ready! Opening browser...")
    threading.Timer(1, lambda: webbrowser.open("http://localhost:5000")).start()
    app.run(debug=False, port=5000)
