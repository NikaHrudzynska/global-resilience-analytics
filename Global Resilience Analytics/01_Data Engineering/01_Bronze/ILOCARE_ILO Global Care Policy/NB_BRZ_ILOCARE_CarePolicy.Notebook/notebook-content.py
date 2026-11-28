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
from functools import reduce
from pyspark.sql import functions as F


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


TOPICS = [
    "Maternity leave",
    "Paternity leave",
    "Parental leave",
    (
        "Health protection for pregnant "
        "and nursing women"
    ),
    "Breastfeeding at work",
    "Childcare services"
]


print(f"Run ID: {run_id}")
print(f"Topics: {len(TOPICS)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD ALL TOPICS
# ------------------------------------------------------------

results = []


for topic in TOPICS:

    print(f"\nRunning: {topic}")


    result = notebookutils.notebook.run(
        "NB_BRZ_Generic_ILO_Care_API",
        1800,
        {
            "p_topic": topic,

            "p_target_folder": (
                "Files/Raw/ilo_care"
            ),

            "p_run_id": run_id,
            "p_timeout": 120
        }
    )


    if not result:
        raise ValueError(
            f"Generic returned empty result: "
            f"{topic}"
        )


    result = json.loads(result)

    results.append(result)


    print(
        f"{topic}: "
        f"{result['rows']:,} rows | "
        f"years: {result['years']}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE DOWNLOADS
# ------------------------------------------------------------

failed = [
    result
    for result in results
    if result.get("status") != "success"
]


print(f"Requested : {len(TOPICS)}")
print(f"Completed : {len(results)}")
print(f"Failed    : {len(failed)}")


if failed:
    raise RuntimeError(
        f"ILO Care downloads failed: {failed}"
    )


if len(results) != len(TOPICS):
    raise ValueError(
        "Not all ILO Care topics were loaded"
    )


print("All ILO Care topics downloaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE BRONZE DATAFRAME
# ------------------------------------------------------------

frames = []


for result in results:

    frame = (
        spark.read
        .option("multiLine", True)
        .json(result["file_path"])

        .withColumn(
            "source",
            F.lit("ILO")
        )

        .withColumn(
            "dataset",
            F.lit(
                "Global Care Policy Portal"
            )
        )

        .withColumn(
            "run_id",
            F.lit(run_id)
        )
    )

    frames.append(frame)


bronze_df = reduce(
    lambda left, right:
        left.unionByName(
            right,
            allowMissingColumns=True
        ),
    frames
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
# VALIDATE BRONZE
# ------------------------------------------------------------

rows = bronze_df.count()

topic_count = (
    bronze_df
    .select("topic")
    .distinct()
    .count()
)

year_count = (
    bronze_df
    .select("year")
    .distinct()
    .count()
)

null_topics = (
    bronze_df
    .filter(
        F.col("topic").isNull()
    )
    .count()
)

null_indicators = (
    bronze_df
    .filter(
        F.col("indicator").isNull()
    )
    .count()
)


print(f"Rows            : {rows:,}")
print(f"Topics          : {topic_count}")
print(f"Distinct years  : {year_count}")
print(f"NULL topics     : {null_topics:,}")
print(f"NULL indicators : {null_indicators:,}")


if rows == 0:
    raise ValueError(
        "ILO Care Bronze dataset is empty"
    )

if topic_count != len(TOPICS):
    raise ValueError(
        f"Expected {len(TOPICS)} topics, "
        f"found {topic_count}"
    )

if null_topics:
    raise ValueError(
        "NULL ILO Care topics found"
    )

if null_indicators:
    raise ValueError(
        "NULL ILO Care indicators found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE BRONZE CARE POLICY
# ------------------------------------------------------------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "bronze_ilo_care_policy"
    )
)


saved_rows = (
    spark.table(
        "bronze_ilo_care_policy"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "bronze_ilo_care_policy row mismatch"
    )


print(
    "bronze_ilo_care_policy "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
