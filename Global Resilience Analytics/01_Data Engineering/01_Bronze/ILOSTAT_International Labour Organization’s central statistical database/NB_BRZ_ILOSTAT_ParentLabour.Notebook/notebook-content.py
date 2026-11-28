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


DATASET_CODE = (
    "GED_PLFP_SEX_HHT_CHL_RT_A"
)


URL = (
    "https://rplumber.ilo.org/data/indicator/"
    f"?id={DATASET_CODE}"
    "&lang=en"
    "&type=label"
    "&format=.csv"
    "&channel=ilostat"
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
    "NB_BRZ_Generic_ILOSTAT_CSV_Ingestion",
    1800,
    {
        "p_dataset": (
            "Prime-age labour force participation "
            "by sex, household type and "
            "presence of children"
        ),

        "p_url": URL,

        "p_file_name": (
            f"{DATASET_CODE}.csv"
        ),

        "p_target_folder": (
            "Files/Raw/ilostat/"
            "parent_labour"
        ),

        "p_run_id": run_id,
        "p_timeout": 300
    }
)


if not result:
    raise ValueError(
        "Generic ILOSTAT notebook returned "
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
        F.lit("ILOSTAT")
    )

    .withColumn(
        "dataset",
        F.lit(
            "Gender Equality and "
            "Non-Discrimination Indicators"
        )
    )

    .withColumn(
        "indicator_code",
        F.lit(DATASET_CODE)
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
# VALIDATE AND SAVE
# ------------------------------------------------------------

rows = bronze_df.count()


if rows == 0:
    raise ValueError(
        "ILOSTAT Parent Labour dataset is empty"
    )


(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "bronze_ilostat_parent_labour"
    )
)


saved_rows = (
    spark.table(
        "bronze_ilostat_parent_labour"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "bronze_ilostat_parent_labour "
        "row mismatch"
    )


print(
    "bronze_ilostat_parent_labour "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
