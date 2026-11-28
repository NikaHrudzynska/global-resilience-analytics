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
# UDCP - Country-Year Organized Violence (CountryYear)
# ------------------------------------------------------------

CONFIG = {
    "p_dataset": "Country-Year Organized Violence",
    "p_version": "26.1",
    "p_url": (
        "https://ucdp.uu.se/downloads/"
        "organizedviolencecy/"
        "organizedviolencecy-261-csv.zip"
    ),
    "p_file_name": "organizedviolencecy-261-csv.zip",
    "p_file_type": "zip_csv",
    "p_target_folder": "Files/Raw/ucdp_country_year"
}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


result = notebookutils.notebook.run(
    "NB_BRZ_Generic_Tabular_Ingestion",
    1200,
    {
        "p_source": "UCDP",
        **CONFIG,
        "p_run_id": run_id,
        "p_timeout": 300
    }
)


print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
