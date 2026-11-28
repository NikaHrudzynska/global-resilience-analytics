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
import re

from datetime import datetime, timezone
from pyspark.sql import functions as F


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


INDICATOR = "SPP_CHLD_SOC_PROT"


URL = (
    "https://sdmx.data.unicef.org/"
    "ws/public/sdmxapi/rest/data/"
    "UNICEF,SOC_PROTECTION,1.0/"
    ".SPP_CHLD_SOC_PROT...."
    "?format=csv-sdmx"
)


print(f"Run ID   : {run_id}")
print(f"Indicator: {INDICATOR}")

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
    "NB_BRZ_Generic_UNICEF_SDMX_API",
    1800,
    {
        "p_dataset": (
            "Children covered by "
            "social protection"
        ),

        "p_url": URL,

        "p_file_name": (
            "SPP_CHLD_SOC_PROT.csv"
        ),

        "p_target_folder": (
            "Files/Raw/unicef/"
            "child_social_protection"
        ),

        "p_run_id": run_id,
        "p_timeout": 300
    }
)


if not result:
    raise ValueError(
        "Generic UNICEF notebook "
        "returned an empty result"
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
# CREATE BRONZE DATAFRAME
# ------------------------------------------------------------

bronze_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("encoding", "UTF-8")
    .option("quote", '"')
    .option("escape", '"')
    .csv(result["file_path"])

    .withColumn(
        "source",
        F.lit("UNICEF")
    )

    .withColumn(
        "dataset",
        F.lit(
            "Social Protection"
        )
    )

    .withColumn(
        "portal_indicator_code",
        F.lit("PV_CHLD_SP")
    )

    .withColumn(
        "sdmx_indicator_code",
        F.lit(INDICATOR)
    )

    .withColumn(
        "run_id",
        F.lit(run_id)
    )
)


rows = bronze_df.count()


print(f"Bronze rows: {rows:,}")

bronze_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN COLUMN NAMES
# ------------------------------------------------------------

def clean_columns(df):

    for old_name in df.columns:

        new_name = re.sub(
            r"[^A-Za-z0-9_]+",
            "_",
            old_name
        ).strip("_").lower()

        df = df.withColumnRenamed(
            old_name,
            new_name
        )

    return df


bronze_df = clean_columns(
    bronze_df
)


print(bronze_df.columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE BRONZE
# ------------------------------------------------------------

rows = bronze_df.count()


if rows == 0:
    raise ValueError(
        "UNICEF Child Social Protection "
        "dataset is empty"
    )


print(f"Rows: {rows:,}")

print(
    "UNICEF Child Social Protection "
    "Bronze validation successful"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE BRONZE TABLE
# ------------------------------------------------------------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "bronze_unicef_child_social_protection"
    )
)


saved_rows = (
    spark.table(
        "bronze_unicef_child_social_protection"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "bronze_unicef_child_social_protection "
        "row mismatch"
    )


print(
    "bronze_unicef_child_social_protection "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
