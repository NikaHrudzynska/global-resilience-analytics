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
# UDCP - Interstate Country Multiple Onset (OnsetInterstate)
# ------------------------------------------------------------

CONFIG = {
    "p_dataset": "Interstate Country Multiple Onset",
    "p_version": "25.1",
    "p_url": (
        "https://ucdp.uu.se/downloads/onset/"
        "ucdp-interstate-country-multiple-onset-251.csv"
    ),
    "p_file_name": (
        "ucdp-interstate-country-multiple-onset-251.csv"
    ),
    "p_file_type": "csv",
    "p_target_folder": "Files/Raw/ucdp_onset"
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
