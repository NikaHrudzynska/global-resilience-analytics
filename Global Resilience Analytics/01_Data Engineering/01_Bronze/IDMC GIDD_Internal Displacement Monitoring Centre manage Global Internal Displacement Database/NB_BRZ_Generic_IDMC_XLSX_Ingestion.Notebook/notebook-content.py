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

p_target_folder = "Files/Raw/idmc"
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
# DOWNLOAD AND VALIDATE XLSX
# ------------------------------------------------------------

if not all([
    p_dataset,
    p_url,
    p_file_name,
    p_run_id
]):
    raise ValueError(
        "Missing IDMC parameters"
    )


response = requests.get(
    p_url,
    timeout=int(p_timeout)
)

response.raise_for_status()


# Validate that Excel can open it
excel_file = pd.ExcelFile(
    io.BytesIO(response.content),
    engine="openpyxl"
)


print(f"Dataset: {p_dataset}")
print(f"Sheets : {excel_file.sheet_names}")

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


notebookutils.fs.mkdirs(folder)


with open(
    local_path,
    "wb"
) as file:
    file.write(response.content)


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

result = {
    "status": "success",
    "dataset": p_dataset,
    "file_path": file_path,
    "sheets": excel_file.sheet_names
}

notebookutils.notebook.exit(
    json.dumps(result)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
