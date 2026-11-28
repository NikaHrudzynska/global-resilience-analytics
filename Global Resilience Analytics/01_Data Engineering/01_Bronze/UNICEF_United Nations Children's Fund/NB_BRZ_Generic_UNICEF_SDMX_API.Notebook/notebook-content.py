# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e7cb0791-eca3-4815-9943-148a3b764f08",
# META       "default_lakehouse_name": "LH_Bronze",
# META       "default_lakehouse_workspace_id": "1333b03d-6741-4bb3-a1e8-da2b90f99cab",
# META       "known_lakehouses": [
# META         {
# META           "id": "e7cb0791-eca3-4815-9943-148a3b764f08"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# ------------------------------------------------------------
# PARAMETERS
# ------------------------------------------------------------

p_dataset = ""
p_url = ""
p_file_name = ""

p_target_folder = "Files/Raw/unicef"
p_run_id = ""

p_timeout = 300

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# IMPORTS
# ------------------------------------------------------------

import io
import json
import requests
import pandas as pd

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE PARAMETERS
# ------------------------------------------------------------

if not all([
    p_dataset,
    p_url,
    p_file_name,
    p_run_id
]):
    raise ValueError(
        "Missing UNICEF ingestion parameters"
    )


if not p_file_name.lower().endswith(".csv"):
    raise ValueError(
        "UNICEF file name must end with .csv"
    )


print(f"Dataset: {p_dataset}")
print(f"Run ID : {p_run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD CSV
# ------------------------------------------------------------

response = requests.get(
    p_url,
    headers={
        "Accept": "text/csv"
    },
    timeout=int(p_timeout)
)

response.raise_for_status()


content_type = (
    response.headers
    .get("Content-Type", "")
    .lower()
)


if not response.content:
    raise ValueError(
        f"UNICEF returned an empty response: "
        f"{p_dataset}"
    )


print(f"HTTP        : {response.status_code}")
print(f"Content-Type: {content_type}")
print(f"Size        : {len(response.content):,} bytes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE CSV
# ------------------------------------------------------------

csv_text = response.content.decode(
    "utf-8-sig"
)


preview_df = pd.read_csv(
    io.StringIO(csv_text),
    dtype=str,
    nrows=20
)


if preview_df.empty:
    raise ValueError(
        f"UNICEF CSV contains no rows: "
        f"{p_dataset}"
    )


print(
    f"Columns: "
    f"{preview_df.columns.tolist()}"
)

print(
    f"Preview rows: "
    f"{len(preview_df):,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE RAW CSV
# ------------------------------------------------------------

folder = (
    f"{p_target_folder}/"
    f"run_id={p_run_id}"
)

file_path = (
    f"{folder}/"
    f"{p_file_name}"
)


notebookutils.fs.mkdirs(
    folder
)


notebookutils.fs.put(
    file_path,
    csv_text,
    True
)


print(f"Saved: {file_path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RETURN RESULT
# ------------------------------------------------------------

notebookutils.notebook.exit(
    json.dumps({
        "status": "success",
        "dataset": p_dataset,
        "file_path": file_path,
        "columns": preview_df.columns.tolist(),
        "run_id": p_run_id
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
