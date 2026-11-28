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


URL = (
    "https://bulks-faostat.fao.org/production/"
    "Food_Security_Data_E_All_Data_(Normalized).zip"
)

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
    "NB_BRZ_Generic_FAOSTAT_ZIP_CSV_Ingestion",
    1800,
    {
        "p_dataset": (
            "FAOSTAT Suite of "
            "Food Security Indicators"
        ),

        "p_url": URL,

        "p_zip_file_name": (
            "FAOSTAT_Food_Security.zip"
        ),

        "p_target_folder": (
            "Files/Raw/faostat/"
            "food_security"
        ),

        "p_run_id": run_id,
        "p_timeout": 300
    }
)


if not result:
    raise ValueError(
        "Generic FAOSTAT notebook "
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
    .csv(result["csv_path"])

    .withColumn(
        "source",
        F.lit("FAOSTAT")
    )

    .withColumn(
        "dataset",
        F.lit(
            "Suite of Food Security Indicators"
        )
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
# CLEAN COLUMN NAMES
# ------------------------------------------------------------

import re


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
# SAVE BRONZE TABLE
# ------------------------------------------------------------

rows = bronze_df.count()


if rows == 0:
    raise ValueError(
        "FAOSTAT Food Security is empty"
    )


(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "bronze_faostat_food_security"
    )
)


saved_rows = (
    spark.table(
        "bronze_faostat_food_security"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "bronze_faostat_food_security "
        "row mismatch"
    )


print(
    "bronze_faostat_food_security "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
