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

p_target_folder = "Files/Raw/ilostat"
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
import os
import json
import gzip
import requests

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD AND VALIDATE
# ------------------------------------------------------------

if not all([
    p_dataset,
    p_url,
    p_file_name,
    p_run_id
]):
    raise ValueError(
        "Missing ILOSTAT ingestion parameters"
    )


response = requests.get(
    p_url,
    timeout=int(p_timeout)
)

response.raise_for_status()


print(f"Dataset : {p_dataset}")
print(f"Size    : {len(response.content):,} bytes")
print(f"Format  : "f"{'GZIP' if response.content.startswith(b'\\x1f\\x8b') else 'CSV'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PREPARE CSV
# ------------------------------------------------------------

if response.content.startswith(b"\x1f\x8b"):

    csv_bytes = gzip.decompress(
        response.content
    )

else:

    csv_bytes = response.content


if not csv_bytes:
    raise ValueError(
        "ILOSTAT CSV is empty"
    )


csv_name = (
    p_file_name
    .replace(".gz", "")
)


if not csv_name.endswith(".csv"):
    csv_name += ".csv"


print(f"CSV     : {csv_name}")
print(f"CSV size: {len(csv_bytes):,} bytes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE RAW FILES
# ------------------------------------------------------------

folder = (
    f"{p_target_folder}/"
    f"run_id={p_run_id}"
)

gz_path = (
    f"{folder}/"
    f"{p_file_name}"
)

csv_path = (
    f"{folder}/"
    f"{csv_name}"
)


notebookutils.fs.mkdirs(folder)


local_gz = (
    f"/lakehouse/default/"
    f"{gz_path}"
)

local_csv = (
    f"/lakehouse/default/"
    f"{csv_path}"
)


with open(local_gz, "wb") as file:
    file.write(response.content)


with open(local_csv, "wb") as file:
    file.write(csv_bytes)


print(f"GZ saved : {gz_path}")
print(f"CSV saved: {csv_path}")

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
        "gz_path": gz_path,
        "csv_path": csv_path,
        "run_id": p_run_id
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
