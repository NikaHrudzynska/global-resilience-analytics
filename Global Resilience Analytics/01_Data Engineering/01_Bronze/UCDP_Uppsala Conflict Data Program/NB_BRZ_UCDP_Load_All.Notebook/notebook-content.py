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
# UDCP - CONFIGURATION
# ------------------------------------------------------------

import json

from datetime import datetime, timezone


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# UDCP - Sources
# ------------------------------------------------------------

sources = [
    {
        "dataset": "Georeferenced Event Dataset",
        "version": "26.1",
        "url": (
            "https://ucdp.uu.se/downloads/ged/"
            "ged261-csv.zip"
        ),
        "file_name": "ged261-csv.zip",
        "file_type": "zip_csv",
        "folder": "Files/Raw/ucdp_ged"
    },
    {
        "dataset": "Country-Year Organized Violence",
        "version": "26.1",
        "url": (
            "https://ucdp.uu.se/downloads/"
            "organizedviolencecy/"
            "organizedviolencecy-261-csv.zip"
        ),
        "file_name": "organizedviolencecy-261-csv.zip",
        "file_type": "zip_csv",
        "folder": "Files/Raw/ucdp_country_year"
    },
    {
        "dataset": "Violent Political Protest GED",
        "version": "26.1.4.1101.2512",
        "url": (
            "https://ucdp.uu.se/downloads/vpp/"
            "GEDEvent_v26_1_4_1101_2512.csv"
        ),
        "file_name": "GEDEvent_v26_1_4_1101_2512.csv",
        "file_type": "csv",
        "folder": "Files/Raw/ucdp_vpp"
    },
    {
        "dataset": "UCDP PRIO Armed Conflict",
        "version": "26.1",
        "url": (
            "https://ucdp.uu.se/downloads/ucdpprio/"
            "ucdp-prio-acd-261-csv.zip"
        ),
        "file_name": "ucdp-prio-acd-261-csv.zip",
        "file_type": "zip_csv",
        "folder": "Files/Raw/ucdp_armed_conflict"
    },
    {
        "dataset": "UCDP Actor Dataset",
        "version": "26.1",
        "url": (
            "https://ucdp.uu.se/downloads/actor/"
            "ucdp-actor-261-csv.zip"
        ),
        "file_name": "ucdp-actor-261-csv.zip",
        "file_type": "zip_csv",
        "folder": "Files/Raw/ucdp_actor"
    },
    {
        "dataset": "Intrastate Country Multiple Onset",
        "version": "25.1",
        "url": (
            "https://ucdp.uu.se/downloads/onset/"
            "ucdp-intrastate-country-multiple-onset-251.csv"
        ),
        "file_name": "ucdp-intrastate-country-multiple-onset-251.csv",
        "file_type": "csv",
        "folder": "Files/Raw/ucdp_onset"
    },
    {
        "dataset": "Interstate Country Multiple Onset",
        "version": "25.1",
        "url": (
            "https://ucdp.uu.se/downloads/onset/"
            "ucdp-interstate-country-multiple-onset-251.csv"
        ),
        "file_name": "ucdp-interstate-country-multiple-onset-251.csv",
        "file_type": "csv",
        "folder": "Files/Raw/ucdp_onset"
    },
    {
        "dataset": "Conflict Termination",
        "version": "4-2024",
        "url": (
            "https://ucdp.uu.se/downloads/monadterm/"
            "UCDPConflictTerminationDataset_v4_2024_Conflict.csv"
        ),
        "file_name": "UCDPConflictTerminationDataset_v4_2024_Conflict.csv",
        "file_type": "csv",
        "folder": "Files/Raw/ucdp_termination"
    },
    {
        "dataset": "External Support Dyad-Year",
        "version": "18.1",
        "url": (
            "https://ucdp.uu.se/downloads/extsup/ESD/"
            "ucdp-esd-dy-181.xlsx"
        ),
        "file_name": "ucdp-esd-dy-181.xlsx",
        "file_type": "xlsx",
        "folder": "Files/Raw/ucdp_external_support"
    }
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# UDCP - Laod All
# ------------------------------------------------------------

results = []


for source in sources:

    result = notebookutils.notebook.run(
        "NB_BRZ_Generic_Tabular_Ingestion",
        1200,
        {
            "p_source": "UCDP",
            "p_dataset": source["dataset"],
            "p_version": source["version"],
            "p_url": source["url"],
            "p_file_name": source["file_name"],
            "p_file_type": source["file_type"],
            "p_target_folder": source["folder"],
            "p_run_id": run_id,
            "p_timeout": 300
        }
    )


    results.append(
        json.loads(result)
    )


    print(
        f"{source['dataset']}: "
        f"{results[-1]['rows']:,} rows"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# UDCP - Validate
# ------------------------------------------------------------

success = [
    result for result in results
    if result["status"] == "success"
]


print(f"Requested: {len(sources)}")
print(f"Loaded   : {len(success)}")


if len(success) != len(sources):
    raise ValueError(
        "Not all UCDP files were loaded"
    )


print("UCDP raw load successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE BRONZE TABLES
# ------------------------------------------------------------

TABLES = {
    "Georeferenced Event Dataset":
        "bronze_ucdp_ged",

    "Country-Year Organized Violence":
        "bronze_ucdp_country_year",

    "Violent Political Protest GED":
        "bronze_ucdp_vpp",

    "UCDP PRIO Armed Conflict":
        "bronze_ucdp_armed_conflict",

    "UCDP Actor Dataset":
        "bronze_ucdp_actor",

    "Intrastate Country Multiple Onset":
        "bronze_ucdp_onset_intrastate",

    "Interstate Country Multiple Onset":
        "bronze_ucdp_onset_interstate",

    "Conflict Termination":
        "bronze_ucdp_termination",

    "External Support Dyad-Year":
        "bronze_ucdp_external_support"
}


for result in results:

    table = TABLES[result["dataset"]]

    df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("quote", '"')
    .option("escape", '"')
    .option("multiLine", True)
    .csv(result["file_path"])
)

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )

    print(
        f"{table}: "
        f"{df.count():,} rows"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
