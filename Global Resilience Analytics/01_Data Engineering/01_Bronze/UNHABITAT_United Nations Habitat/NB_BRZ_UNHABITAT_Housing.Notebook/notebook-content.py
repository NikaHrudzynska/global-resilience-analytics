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
import pandas as pd

from datetime import datetime, timezone
from pyspark.sql import functions as F


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


URL = (
    "https://guo-un-habitat.maps.arcgis.com/"
    "sharing/rest/content/items/"
    "abcc290e8aa940f2a4deade7a338c6d6/data"
)


FILE_NAME = (
    "UNHabitat_SDG_11_1_1_"
    "Housing_Slums_Inadequate_Housing.xlsx"
)


print(f"Run ID: {run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD RAW XLSX
# ------------------------------------------------------------

result = notebookutils.notebook.run(
    "NB_BRZ_Generic_UNHABITAT_XLSX_Ingestion",
    1800,
    {
        "p_dataset": (
            "UN-Habitat SDG 11.1.1 "
            "Housing, Slums and "
            "Informal Settlements"
        ),

        "p_url": URL,

        "p_file_name": FILE_NAME,

        "p_target_folder": (
            "Files/Raw/unhabitat/housing"
        ),

        "p_run_id": run_id,
        "p_timeout": 300
    }
)


if not result:
    raise ValueError(
        "Generic UN-Habitat notebook "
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
# OPEN WORKBOOK
# ------------------------------------------------------------

local_path = (
    f"/lakehouse/default/"
    f"{result['file_path']}"
)


excel_file = pd.ExcelFile(
    local_path,
    engine="openpyxl"
)


print("Sheets:")

for sheet in excel_file.sheet_names:
    print(f"- {sheet}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE SHEETS
# ------------------------------------------------------------

sheet_profile = []


for sheet in excel_file.sheet_names:

    sheet_df = pd.read_excel(
        local_path,
        sheet_name=sheet,
        header=None,
        engine="openpyxl"
    )

    sheet_profile.append({
        "sheet_name": sheet,
        "rows": len(sheet_df),
        "columns": len(sheet_df.columns)
    })


sheet_profile_pd = pd.DataFrame(
    sheet_profile
)


display(sheet_profile_pd)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# LOAD SOURCE DATA
# ------------------------------------------------------------

source_pd = pd.read_excel(
    local_path,
    sheet_name="SDG 11-1-1 2024",
    header=0,
    engine="openpyxl"
)


print(
    f"Source rows: {len(source_pd):,}"
)

print("Columns:")

for i, column in enumerate(
    source_pd.columns
):
    print(
        f"{i}: {column}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE BRONZE DATAFRAME
# ------------------------------------------------------------

source_pd = source_pd.rename(
    columns={
        source_pd.columns[3]:
            "country_code",

        source_pd.columns[4]:
            "country_name",

        source_pd.columns[5]:
            "sdg_region",

        source_pd.columns[6]:
            "sdg_subregion",

        source_pd.columns[7]:
            "slum_informal_pct",

        source_pd.columns[8]:
            "inadequate_housing_pct",

        source_pd.columns[9]:
            "unit",

        source_pd.columns[10]:
            "year",

        source_pd.columns[11]:
            "data_source",

        source_pd.columns[12]:
            "footnote"
    }
)


bronze_pd = source_pd[
    [
        "country_code",
        "country_name",
        "sdg_region",
        "sdg_subregion",
        "slum_informal_pct",
        "inadequate_housing_pct",
        "unit",
        "year",
        "data_source",
        "footnote"
    ]
].copy()


bronze_df = (
    spark.createDataFrame(
        bronze_pd
    )

    .withColumn(
        "country_code",
        F.col("country_code")
        .cast("string")
    )

    .withColumn(
        "year",
        F.col("year")
        .cast("int")
    )

    .withColumn(
        "slum_informal_pct",
        F.col("slum_informal_pct")
        .cast("double")
    )

    .withColumn(
        "inadequate_housing_pct",
        F.col("inadequate_housing_pct")
        .cast("double")
    )

    .withColumn(
        "source",
        F.lit("UN-Habitat")
    )

    .withColumn(
        "dataset",
        F.lit(
            "SDG 11.1.1 Housing, Slums "
            "and Informal Settlements"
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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE COMPONENT COVERAGE
# ------------------------------------------------------------

coverage = (
    bronze_df

    .agg(
        F.count("*")
        .alias("total_rows"),

        F.count(
            "slum_informal_pct"
        )
        .alias("slum_rows"),

        F.count(
            "inadequate_housing_pct"
        )
        .alias("inadequate_rows"),

        F.countDistinct(
            F.when(
                F.col("slum_informal_pct")
                .isNotNull(),
                F.col("country_name")
            )
        )
        .alias("slum_countries"),

        F.countDistinct(
            F.when(
                F.col("inadequate_housing_pct")
                .isNotNull(),
                F.col("country_name")
            )
        )
        .alias("inadequate_countries")
    )
)


display(coverage)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE YEAR COVERAGE
# ------------------------------------------------------------

slum_years = (
    bronze_df

    .filter(
        F.col("slum_informal_pct")
        .isNotNull()
    )

    .groupBy("year")

    .agg(
        F.count("*")
        .alias("observations"),

        F.countDistinct(
            "country_name"
        )
        .alias("countries")
    )

    .withColumn(
        "component",
        F.lit("SLUM_INFORMAL")
    )
)


housing_years = (
    bronze_df

    .filter(
        F.col("inadequate_housing_pct")
        .isNotNull()
    )

    .groupBy("year")

    .agg(
        F.count("*")
        .alias("observations"),

        F.countDistinct(
            "country_name"
        )
        .alias("countries")
    )

    .withColumn(
        "component",
        F.lit(
            "HOUSING_COST_OVERBURDEN"
        )
    )
)


display(
    slum_years
    .unionByName(
        housing_years
    )
    .orderBy(
        "component",
        "year"
    )
)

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

null_years = (
    bronze_df
    .filter(
        F.col("year").isNull()
    )
    .count()
)

invalid_slum = (
    bronze_df
    .filter(
        (F.col("slum_informal_pct") < 0)
        |
        (F.col("slum_informal_pct") > 100)
    )
    .count()
)

invalid_housing = (
    bronze_df
    .filter(
        (F.col("inadequate_housing_pct") < 0)
        |
        (F.col("inadequate_housing_pct") > 100)
    )
    .count()
)


print(f"Rows                    : {rows:,}")
print(f"NULL years              : {null_years:,}")
print(f"Invalid slum values     : {invalid_slum:,}")
print(f"Invalid housing values  : {invalid_housing:,}")


if rows == 0:
    raise ValueError(
        "UN-Habitat housing dataset is empty"
    )

if null_years:
    raise ValueError(
        "NULL UN-Habitat reference years found"
    )

if invalid_slum:
    raise ValueError(
        "Invalid slum/informal values found"
    )

if invalid_housing:
    raise ValueError(
        "Invalid inadequate-housing values found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE BRONZE
# ------------------------------------------------------------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(
        "bronze_unhabitat_housing"
    )
)


saved_rows = (
    spark.table(
        "bronze_unhabitat_housing"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "bronze_unhabitat_housing "
        "row mismatch"
    )


print(
    "bronze_unhabitat_housing "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
