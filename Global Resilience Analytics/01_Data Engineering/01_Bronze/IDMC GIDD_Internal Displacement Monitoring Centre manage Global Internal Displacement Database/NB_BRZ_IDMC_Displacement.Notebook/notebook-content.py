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


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


URL = (
    "https://helix-tools-api.idmcdb.org/"
    "external-api/gidd/displacements/"
    "displacement-export/"
    "?start_year=2008"
    "&end_year=2025"
    "&client_id=IDMCWSHSOLO009"
    "&release_environment=RELEASE"
)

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
    "NB_BRZ_Generic_IDMC_XLSX_Ingestion",
    1200,
    {
        "p_dataset": "GIDD Annual Displacement",
        "p_url": URL,

        "p_file_name": (
            "IDMC_Internal_Displacement_"
            "Conflict-Violence_Disasters.xlsx"
        ),

        "p_target_folder": (
            "Files/Raw/idmc/displacement"
        ),

        "p_run_id": run_id,
        "p_timeout": 300
    }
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
# INSPECT WORKBOOK
# ------------------------------------------------------------

import pandas as pd


local_path = (
    f"/lakehouse/default/"
    f"{result['file_path']}"
)


excel_file = pd.ExcelFile(
    local_path,
    engine="openpyxl"
)


print(
    f"Sheets: {excel_file.sheet_names}"
)


for sheet in excel_file.sheet_names:

    print(f"--- {sheet} ---")

    preview = pd.read_excel(
        local_path,
        sheet_name=sheet,
        header=None,
        nrows=15,
        engine="openpyxl"
    )

    display(preview)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# LOAD IDMC SHEETS
# ------------------------------------------------------------

displacement_pd = pd.read_excel(
    local_path,
    sheet_name="1_Displacement_data",
    header=0,
    engine="openpyxl"
)

demography_pd = pd.read_excel(
    local_path,
    sheet_name="3_IDPs_SADD_estimates",
    header=0,
    engine="openpyxl"
)


print(
    f"Displacement rows: "
    f"{len(displacement_pd):,}"
)

print(
    f"Demography rows   : "
    f"{len(demography_pd):,}"
)

print("Displacement columns:")
print(displacement_pd.columns.tolist())

print("Demography columns:")
print(demography_pd.columns.tolist())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE BRONZE DATAFRAMES
# ------------------------------------------------------------

from pyspark.sql import functions as F


displacement_df = (
    spark.createDataFrame(
        displacement_pd.astype("string")
    )
    .withColumn(
        "source",
        F.lit("IDMC")
    )
    .withColumn(
        "dataset",
        F.lit("GIDD Annual Displacement")
    )
    .withColumn(
        "run_id",
        F.lit(run_id)
    )
)


demography_df = (
    spark.createDataFrame(
        demography_pd.astype("string")
    )
    .withColumn(
        "source",
        F.lit("IDMC")
    )
    .withColumn(
        "dataset",
        F.lit("GIDD IDP Sex and Age Estimates")
    )
    .withColumn(
        "run_id",
        F.lit(run_id)
    )
)


print(
    f"Displacement rows: "
    f"{displacement_df.count():,}"
)

print(
    f"Demography rows   : "
    f"{demography_df.count():,}"
)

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


displacement_df = clean_columns(
    displacement_df
)

demography_df = clean_columns(
    demography_df
)


print("Displacement columns:")
print(displacement_df.columns)

print("Demography columns:")
print(demography_df.columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE BRONZE
# ------------------------------------------------------------

displacement_rows = displacement_df.count()

displacement_keys = (
    displacement_df
    .select(
        "iso3",
        "year"
    )
    .distinct()
    .count()
)


demography_rows = demography_df.count()

demography_keys = (
    demography_df
    .select(
        "iso3",
        "year",
        "sex",
        "cause"
    )
    .distinct()
    .count()
)


print(f"Displacement rows : {displacement_rows:,}")
print(f"Country-year keys : {displacement_keys:,}")

print(f"Demography rows   : {demography_rows:,}")
print(f"Demography keys   : {demography_keys:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE BRONZE TABLES
# ------------------------------------------------------------

(
    displacement_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(
        "bronze_idmc_displacement"
    )
)


(
    demography_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(
        "bronze_idmc_displacement_demography"
    )
)


print(
    "Created: bronze_idmc_displacement"
)

print(
    "Created: bronze_idmc_displacement_demography"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RECONCILE
# ------------------------------------------------------------

saved_displacement = (
    spark.table(
        "bronze_idmc_displacement"
    )
    .count()
)

saved_demography = (
    spark.table(
        "bronze_idmc_displacement_demography"
    )
    .count()
)


print(
    f"Displacement: "
    f"{len(displacement_pd):,} → "
    f"{saved_displacement:,}"
)

print(
    f"Demography  : "
    f"{len(demography_pd):,} → "
    f"{saved_demography:,}"
)


if saved_displacement != len(displacement_pd):
    raise ValueError(
        "IDMC displacement row mismatch"
    )


if saved_demography != len(demography_pd):
    raise ValueError(
        "IDMC demography row mismatch"
    )


print("IDMC Bronze reconciliation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
