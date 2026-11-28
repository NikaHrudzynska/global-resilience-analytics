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
p_endpoint = ""
p_file_name = ""

p_params_json = "{}"

p_target_folder = "Files/Raw/unhcr"
p_run_id = ""

p_limit = 5000
p_timeout = 120
p_max_retries = 3

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# IMPORTS
# ------------------------------------------------------------

import json
import time
import requests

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
    p_endpoint,
    p_file_name,
    p_run_id
]):
    raise ValueError(
        "Missing UNHCR ingestion parameters"
    )


try:
    base_params = json.loads(
        p_params_json
    )

except json.JSONDecodeError as error:
    raise ValueError(
        "p_params_json is not valid JSON"
    ) from error


if not isinstance(base_params, dict):
    raise ValueError(
        "p_params_json must contain a JSON object"
    )


print(f"Dataset : {p_dataset}")
print(f"Endpoint: {p_endpoint}")
print(f"Run ID  : {p_run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD ALL PAGES
# ------------------------------------------------------------

records = []
page = 1

while True:

    response = requests.get(
        p_endpoint,
        params={
            **base_params,
            "page": page,
            "limit": int(p_limit)
        },
        headers={
            "Accept": "application/json"
        },
        timeout=int(p_timeout)
    )

    response.raise_for_status()

    data = response.json()

    rows = (
        data.get("items")
        or data.get("results")
        or data.get("data")
        or []
    )

    records.extend(rows)

    last_page = int(
        data.get("maxPages")
        or data.get("last_page")
        or data.get("total_pages")
        or page
    )

    print(
        f"Page {page}/{last_page}: "
        f"{len(rows):,} rows"
    )

    if page >= last_page or not rows:
        break

    page += 1


if not records:
    raise ValueError(
        f"No data returned for {p_dataset}"
    )


print(f"Total rows: {len(records):,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE RAW JSON
# ------------------------------------------------------------

folder = (
    f"{p_target_folder}/"
    f"run_id={p_run_id}"
)

file_path = (
    f"{folder}/"
    f"{p_file_name}"
)


notebookutils.fs.mkdirs(folder)

notebookutils.fs.put(
    file_path,
    json.dumps(
        records,
        ensure_ascii=False
    ),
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
        "rows": len(records),
        "pages": page
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
