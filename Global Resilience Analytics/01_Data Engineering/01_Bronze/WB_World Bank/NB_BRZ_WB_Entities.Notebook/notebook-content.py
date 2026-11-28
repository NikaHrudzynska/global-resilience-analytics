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

# CELL ********************

# IMPORTS

import json
import requests

from datetime import datetime, timezone
from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# DOWNLOAD

run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)

response = requests.get(
    "https://api.worldbank.org/v2/country",
    params={
        "format": "json",
        "per_page": 400
    },
    timeout=60
)

response.raise_for_status()

_, entities = response.json()

if not entities:
    raise ValueError(
        "No World Bank entities returned"
    )

print(f"Entities: {len(entities):,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# SAVE RAW + TABLE

path = (
    "Files/Raw/world_bank_entities/"
    f"run_id={run_id}/entities.json"
)

notebookutils.fs.mkdirs(
    path.rsplit("/", 1)[0]
)

notebookutils.fs.put(
    path,
    json.dumps(
        entities,
        ensure_ascii=False
    ),
    True
)


entity_df = (
    spark.createDataFrame(entities)
    .withColumn("source", F.lit("World Bank"))
    .withColumn("run_id", F.lit(run_id))
)


(
    entity_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "bronze_worldbank_entities"
    )
)


print(
    f"bronze_worldbank_entities: "
    f"{entity_df.count():,} rows"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
