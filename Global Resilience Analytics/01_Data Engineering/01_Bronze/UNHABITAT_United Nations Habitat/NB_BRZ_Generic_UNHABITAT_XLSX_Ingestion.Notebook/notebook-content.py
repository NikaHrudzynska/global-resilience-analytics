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

p_target_folder = "Files/Raw/unhabitat"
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
        "Missing UN-Habitat ingestion parameters"
    )


if not p_file_name.lower().endswith(".xlsx"):
    raise ValueError(
        "UN-Habitat file name must end with .xlsx"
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
# DOWNLOAD XLSX
# ------------------------------------------------------------

response = requests.get(
    p_url,
    headers={
        "User-Agent": (
            "Mozilla/5.0 "
            "(Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 "
            "(KHTML, like Gecko) "
            "Chrome/131.0 Safari/537.36"
        ),
        "Accept": (
            "application/vnd.openxmlformats-"
            "officedocument.spreadsheetml.sheet,"
            "application/octet-stream,"
            "*/*"
        )
    },
    timeout=int(p_timeout),
    allow_redirects=True
)


response.raise_for_status()


if not response.content:
    raise ValueError(
        "UN-Habitat returned an empty response"
    )


print(f"HTTP         : {response.status_code}")
print(f"Final URL    : {response.url}")
print(
    f"Content-Type : "
    f"{response.headers.get('Content-Type')}"
)
print(
    f"Size         : "
    f"{len(response.content):,} bytes"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE WORKBOOK
# ------------------------------------------------------------

try:

    excel_file = pd.ExcelFile(
        io.BytesIO(response.content),
        engine="openpyxl"
    )

except Exception as error:

    raise ValueError(
        "UN-Habitat response is not "
        "a valid XLSX workbook"
    ) from error


sheets = excel_file.sheet_names


if not sheets:
    raise ValueError(
        "UN-Habitat workbook contains no sheets"
    )


print(f"Sheets: {sheets}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE RAW XLSX
# ------------------------------------------------------------

folder = (
    f"{p_target_folder}/"
    f"run_id={p_run_id}"
)

file_path = (
    f"{folder}/"
    f"{p_file_name}"
)

local_path = (
    f"/lakehouse/default/"
    f"{file_path}"
)


notebookutils.fs.mkdirs(
    folder
)


with open(
    local_path,
    "wb"
) as file:

    file.write(
        response.content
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
        "sheets": sheets,
        "size_bytes": len(
            response.content
        ),
        "run_id": p_run_id
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
