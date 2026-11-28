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

# PARAMETERS

p_indicator_code = ""
p_indicator_name = ""

p_run_id = ""
p_per_page = 1000
p_timeout = 60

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
import requests

from datetime import datetime, timezone

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD
# ------------------------------------------------------------

import time


url = (
    "https://api.worldbank.org/v2/"
    f"country/all/indicator/{p_indicator_code}"
)

records = []
page = 1


while True:

    for attempt in range(3):

        try:
            response = requests.get(
                url,
                params={
                    "format": "json",
                    "page": page,
                    "per_page": int(p_per_page)
                },
                timeout=int(p_timeout)
            )

            response.raise_for_status()
            break

        except requests.RequestException:

            if attempt == 2:
                raise

            print(
                f"Retry {attempt + 1} | "
                f"{p_indicator_code} | page {page}"
            )

            time.sleep(3)


    data = response.json()

    if len(data) < 2:
        raise ValueError(
            f"Unexpected response: {data}"
        )


    metadata = data[0]
    records.extend(data[1] or [])


    if page >= int(metadata["pages"]):
        break

    page += 1


print(
    f"{p_indicator_code}: "
    f"{len(records):,} rows | "
    f"{page} pages"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# SAVE RAW JSON

path = (
    "Files/Raw/world_bank/"
    f"run_id={p_run_id}/"
    f"{p_indicator_code}.json"
)

notebookutils.fs.mkdirs(
    path.rsplit("/", 1)[0]
)

notebookutils.fs.put(
    path,
    json.dumps(
        {
            "indicator_code": p_indicator_code,
            "indicator_name": p_indicator_name,
            "records": records
        },
        ensure_ascii=False
    ),
    True
)

print(f"Saved: {path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# RETURN RESULT

notebookutils.notebook.exit(
    json.dumps(
        {
            "status": "success",
            "indicator_code": p_indicator_code,
            "indicator_name": p_indicator_name,
            "file_path": path,
            "rows": len(records)
        }
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
