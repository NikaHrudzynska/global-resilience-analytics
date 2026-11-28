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

# CONFIGURATION

import json

from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import functions as F


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


INDICATORS = {
    "SP.POP.TOTL":
        "Population, total",

    "SP.DYN.TFRT.IN":
        "Fertility rate, total",

    "NY.GDP.PCAP.CD":
        "GDP per capita",

    "FP.CPI.TOTL.ZG":
        "Inflation",

    "SL.UEM.TOTL.ZS":
        "Unemployment",

    "SP.URB.TOTL.IN.ZS":
        "Urban population",

    "SH.XPD.CHEX.GD.ZS":
        "Health expenditure",

    "MS.MIL.XPND.CD":
        "Military expenditure"
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# LOAD ALL INDICATORS

results = []

for code, name in INDICATORS.items():

    result = notebookutils.notebook.run(
        "NB_BRZ_Generic_WorldBank_API",
        600,
        {
            "p_indicator_code": code,
            "p_indicator_name": name,
            "p_run_id": run_id,
            "p_per_page": 5000,
            "p_timeout": 120
        }
    )

    results.append(
        json.loads(result)
    )


print(
    f"Loaded: {len(results)}/"
    f"{len(INDICATORS)} indicators"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CREATE BRONZE TABLE

frames = []

for result in results:

    raw = (
        spark.read
        .option("multiLine", True)
        .json(result["file_path"])
    )

    frame = (
        raw
        .select(
            F.explode("records")
            .alias("record")
        )
        .select(
            "record.*"
        )
        .withColumn(
            "indicator_code",
            F.lit(result["indicator_code"])
        )
        .withColumn(
            "indicator_name",
            F.lit(result["indicator_name"])
        )
        .withColumn(
            "source",
            F.lit("World Bank")
        )
        .withColumn(
            "dataset",
            F.lit(
                "World Development Indicators"
            )
        )
        .withColumn(
            "run_id",
            F.lit(run_id)
        )
    )

    frames.append(frame)


bronze_df = reduce(
    lambda a, b:
        a.unionByName(
            b,
            allowMissingColumns=True
        ),
    frames
)


(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("bronze_worldbank")
)


print(
    f"bronze_worldbank: "
    f"{bronze_df.count():,} rows"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# LOAD WORLD BANK ENTITIES

notebookutils.notebook.run(
    "NB_BRZ_WB_Entities",
    600
)

print(
    "bronze_worldbank_entities created"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# VALIDATE

wb = spark.table(
    "bronze_worldbank"
)

entities = spark.table(
    "bronze_worldbank_entities"
)


indicator_count = (
    wb
    .select("indicator_code")
    .distinct()
    .count()
)


print(
    f"World Bank rows : "
    f"{wb.count():,}"
)

print(
    f"Indicators      : "
    f"{indicator_count}"
)

print(
    f"Entities        : "
    f"{entities.count():,}"
)


if indicator_count != 8:
    raise ValueError(
        f"Expected 8 indicators, "
        f"found {indicator_count}"
    )


print("World Bank Bronze complete")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
