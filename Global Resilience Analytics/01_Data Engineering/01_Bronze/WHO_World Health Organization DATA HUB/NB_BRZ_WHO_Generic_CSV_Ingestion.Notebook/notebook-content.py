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

p_source = ""
p_dataset = ""

p_item_code = ""
p_item_name = ""

p_url = ""
p_file_name = ""

p_target_folder = "Files/Raw"

p_run_id = ""

p_max_retries = 3
p_retry_seconds = 3
p_timeout_seconds = 120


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
import time
import requests
import pandas as pd

from datetime import datetime, timezone

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE PARAMETERS
# ------------------------------------------------------------

required_parameters = {
    "p_source": p_source,
    "p_dataset": p_dataset,
    "p_item_code": p_item_code,
    "p_item_name": p_item_name,
    "p_url": p_url,
    "p_file_name": p_file_name
}

missing_parameters = [
    name
    for name, value in required_parameters.items()
    if not str(value).strip()
]

if missing_parameters:
    raise ValueError(
        f"Missing parameters: {missing_parameters}"
    )


if not p_run_id:

    p_run_id = (
        datetime.now(timezone.utc)
        .strftime("%Y%m%d_%H%M%S")
    )


target_path = (
    f"{p_target_folder}/"
    f"{p_source.lower()}/"
    f"run_id={p_run_id}/"
    f"{p_file_name}"
)

local_path = (
    f"/lakehouse/default/"
    f"{target_path}"
)


print(f"Source     : {p_source}")
print(f"Dataset    : {p_dataset}")
print(f"Item       : {p_item_code}")
print(f"Run ID     : {p_run_id}")
print(f"Target path: {target_path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD AND VALIDATE CSV
# ------------------------------------------------------------

for attempt in range(1, int(p_max_retries) + 1):

    try:
        response = requests.get(
            p_url,
            timeout=int(p_timeout_seconds)
        )

        print(
            f"Attempt {attempt} | "
            f"HTTP {response.status_code}"
        )

        response.raise_for_status()
        break

    except requests.RequestException:

        if attempt == int(p_max_retries):
            raise

        time.sleep(int(p_retry_seconds))


# Validate response type
content_type = response.headers.get(
    "content-type", ""
).lower()

if "text/html" in content_type:
    raise ValueError(
        f"{p_item_code}: HTML returned instead of CSV"
    )


# Validate CSV
try:
    validation_df = pd.read_csv(
        io.BytesIO(response.content),
        dtype=str,
        low_memory=False
    )

except Exception as error:
    raise ValueError(
        f"{p_item_code}: Invalid CSV - {error}"
    )


if validation_df.empty:
    raise ValueError(
        f"{p_item_code}: CSV contains no rows"
    )


print(f"Rows   : {len(validation_df):,}")
print(f"Columns: {len(validation_df.columns)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE ORIGINAL CSV
# ------------------------------------------------------------

folder_path = target_path.rsplit("/", 1)[0]

notebookutils.fs.mkdirs(folder_path)

with open(local_path, "wb") as file:
    file.write(response.content)

print(f"CSV saved: {target_path}")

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
    "source": p_source,
    "dataset": p_dataset,
    "item_code": p_item_code,
    "item_name": p_item_name,
    "run_id": p_run_id,
    "file_path": target_path,
    "rows": len(validation_df),
    "columns": len(
        validation_df.columns
    )
}


notebookutils.notebook.exit(
    json.dumps(result)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
