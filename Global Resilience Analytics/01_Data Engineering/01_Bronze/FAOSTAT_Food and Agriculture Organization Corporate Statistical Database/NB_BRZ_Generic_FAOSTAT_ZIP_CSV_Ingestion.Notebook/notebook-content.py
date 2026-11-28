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
p_zip_file_name = ""

p_target_folder = "Files/Raw/faostat"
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
import zipfile
import requests

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD AND VALIDATE ZIP
# ------------------------------------------------------------

if not all([
    p_dataset,
    p_url,
    p_zip_file_name,
    p_run_id
]):
    raise ValueError(
        "Missing FAOSTAT ingestion parameters"
    )


headers = {
    "User-Agent": (
        "Mozilla/5.0 "
        "(Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 "
        "(KHTML, like Gecko) "
        "Chrome/131.0 Safari/537.36"
    ),
    "Accept": (
        "application/zip,"
        "application/octet-stream,"
        "*/*"
    ),
    "Referer": "https://www.fao.org/faostat/en/"
}


response = requests.get(
    p_url,
    headers=headers,
    timeout=int(p_timeout),
    allow_redirects=True
)


print(f"HTTP       : {response.status_code}")
print(f"Final URL  : {response.url}")
print(f"Content-Type: {response.headers.get('Content-Type')}")
print(f"Size       : {len(response.content):,} bytes")


response.raise_for_status()


if not zipfile.is_zipfile(
    io.BytesIO(response.content)
):
    raise ValueError(
        "FAOSTAT response is not a valid ZIP file"
    )


zip_file = zipfile.ZipFile(
    io.BytesIO(response.content)
)


csv_files = [
    name
    for name in zip_file.namelist()
    if name.lower().endswith(".csv")
]


if not csv_files:
    raise ValueError(
        "No CSV files found in FAOSTAT ZIP"
    )


print(f"Dataset  : {p_dataset}")
print(f"CSV files: {csv_files}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SELECT DATA CSV
# ------------------------------------------------------------

data_files = [
    name
    for name in csv_files
    if "all_data" in name.lower()
    and "normalized" in name.lower()
]


if len(data_files) != 1:
    raise ValueError(
        f"Expected one normalized data CSV, "
        f"found: {data_files}"
    )


csv_name = data_files[0]

csv_bytes = zip_file.read(
    csv_name
)


print(f"Selected: {csv_name}")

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

zip_path = (
    f"{folder}/"
    f"{p_zip_file_name}"
)

csv_file_name = os.path.basename(
    csv_name
)

csv_path = (
    f"{folder}/"
    f"{csv_file_name}"
)


notebookutils.fs.mkdirs(folder)


local_zip_path = (
    f"/lakehouse/default/"
    f"{zip_path}"
)

local_csv_path = (
    f"/lakehouse/default/"
    f"{csv_path}"
)


with open(local_zip_path, "wb") as file:
    file.write(response.content)


with open(local_csv_path, "wb") as file:
    file.write(csv_bytes)


print(f"ZIP saved: {zip_path}")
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
        "zip_path": zip_path,
        "csv_path": csv_path,
        "csv_file_name": csv_file_name,
        "run_id": p_run_id
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
