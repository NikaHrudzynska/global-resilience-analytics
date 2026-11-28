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
# CONFIGURATION
# ------------------------------------------------------------

import json

from datetime import datetime, timezone


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


sources = [
    ("WHOSIS_000001", "Life expectancy at birth", "90E2E48"),
    ("WHOSIS_000002", "Healthy life expectancy at birth", "C64284D"),
    ("MDG_0000000026", "Maternal mortality ratio", "AC597B1"),

    (
        "NEONATAL_MORTALITY",
        "Neonatal mortality rate per 1,000 live births",
        "A4C49D3"
    ),

    (
        "UNDER_FIVE_MORTALITY",
        "Under-five mortality rate per 1,000 live births",
        "2322814"
    ),

    (
        "UHC_INDEX_REPORTED",
        "UHC Service Coverage Index",
        "9A706FD"
    ),

    (
        "HWF_0001",
        "Density of physicians per 10,000 population",
        "217795A"
    ),

    (
        "HWF_0006",
        "Density of nursing and midwifery personnel per 10,000 population",
        "5C8435F"
    ),

    (
        "MDG_0000000025",
        "Births attended by skilled health personnel",
        "1772666"
    ),

    (
        "FAMILY_PLANNING_MODERN",
        "Family-planning need satisfied with modern methods",
        "8074BD9"
    ),

    (
        "ALCOHOL_CONSUMPTION",
        "Alcohol consumption per capita among people aged 15+",
        "EE6F72A"
    ),

    (
        "SDGSUICIDE",
        "Suicide mortality rate",
        "16BBF41"
    ),

    (
        "SDGIPV12M",
        "Intimate partner violence in the previous 12 months",
        "F8524F2"
    ),

    (
        "HOMICIDE_MORTALITY",
        "Mortality rate due to homicide per 100,000 population",
        "361734E"
    )
]


print(f"Run ID : {run_id}")
print(f"Files  : {len(sources)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# LOAD ALL WHO FILES
# ------------------------------------------------------------

results = []


for code, name, unique_id in sources:

    url = (
        "https://srhdpeuwpubsa.blob.core.windows.net/"
        f"whdh/DATADOT/INDICATOR/{unique_id}_ALL_LATEST.csv"
    )


    result = notebookutils.notebook.run(
        "NB_BRZ_WHO_Generic_CSV_Ingestion",
        600,
        {
            "p_source": "WHO",
            "p_dataset": "World Health Data Hub",

            "p_item_code": code,
            "p_item_name": name,

            "p_url": url,
            "p_file_name": f"{code}.csv",

            "p_target_folder": "Files/Raw",
            "p_run_id": run_id,

            "p_max_retries": 3,
            "p_retry_seconds": 3,
            "p_timeout_seconds": 120
        }
    )


    results.append(
        json.loads(result)
    )


    print(
        f"{code}: "
        f"{results[-1]['rows']:,} rows"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

success = [
    result
    for result in results
    if result["status"] == "success"
]


print(f"Requested : {len(sources)}")
print(f"Loaded    : {len(success)}")


if len(success) != len(sources):
    raise ValueError(
        "Not all WHO files were loaded"
    )


print("WHO raw load successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE BRONZE WHO
# ------------------------------------------------------------

from functools import reduce

from pyspark.sql import functions as F


frames = []


for result in results:

    frame = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(result["file_path"])

        .withColumn(
            "selected_indicator_code",
            F.lit(result["item_code"])
        )

        .withColumn(
            "selected_indicator_name",
            F.lit(result["item_name"])
        )

        .withColumn(
            "source_run_id",
            F.lit(run_id)
        )

        .withColumn(
            "source",
            F.lit("WHO")
        )

        .withColumn(
            "dataset",
            F.lit("World Health Data Hub")
        )
    )

    frames.append(frame)


bronze_who_df = reduce(
    lambda a, b:
        a.unionByName(
            b,
            allowMissingColumns=True
        ),
    frames
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE BRONZE WHO
# ------------------------------------------------------------

rows = bronze_who_df.count()

indicators = (
    bronze_who_df
    .select("selected_indicator_code")
    .distinct()
    .count()
)


if indicators != len(sources):
    raise ValueError(
        f"Expected {len(sources)} indicators, "
        f"found {indicators}"
    )


(
    bronze_who_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("bronze_who")
)


print(f"bronze_who: {rows:,} rows")
print(f"Indicators: {indicators}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
