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

# ------------------------------------------------------------
# CONFIGURATION
# ------------------------------------------------------------

import json

from datetime import datetime, timezone
from pyspark.sql import functions as F


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


ENDPOINT = (
    "https://api.unhcr.org/"
    "population/v1/population/"
)


PARAMS = {
    "yearFrom": 1951,
    "yearTo": 2025,
    "coo_all": True,
    "coa_all": True,
    "cf_type": "ISO"
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD RAW DATA
# ------------------------------------------------------------

result = notebookutils.notebook.run(
    "NB_BRZ_Generic_UNHCR_API",
    1800,
    {
        "p_dataset": "UNHCR Population",
        "p_endpoint": ENDPOINT,
        "p_file_name": "population.json",

        "p_params_json": json.dumps(
            PARAMS
        ),

        "p_target_folder": (
            "Files/Raw/unhcr/population"
        ),

        "p_run_id": run_id,
        "p_limit": 5000,
        "p_timeout": 120
    }
)


if not result:
    raise ValueError(
        "Generic UNHCR notebook returned "
        "an empty result"
    )


result = json.loads(result)

print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE BRONZE TABLE
# ------------------------------------------------------------

bronze_df = (
    spark.read
    .option("multiLine", True)
    .json(result["file_path"])

    .withColumn(
        "source",
        F.lit("UNHCR")
    )

    .withColumn(
        "dataset",
        F.lit("Refugee Population Statistics")
    )

    .withColumn(
        "run_id",
        F.lit(run_id)
    )
)


print(
    f"Bronze rows: "
    f"{bronze_df.count():,}"
)

bronze_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE AND SAVE
# ------------------------------------------------------------

rows = bronze_df.count()


if rows == 0:
    raise ValueError(
        "UNHCR Population returned no rows"
    )


(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(
        "bronze_unhcr_population"
    )
)


saved_rows = (
    spark.table(
        "bronze_unhcr_population"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "bronze_unhcr_population "
        "row mismatch"
    )


print(
    "bronze_unhcr_population "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
