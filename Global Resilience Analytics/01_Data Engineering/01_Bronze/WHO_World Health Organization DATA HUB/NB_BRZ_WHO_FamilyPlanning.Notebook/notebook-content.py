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
# WHO - FAMILY PLANNING
# ------------------------------------------------------------

from datetime import datetime, timezone


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


result = notebookutils.notebook.run(
    "NB_BRZ_WHO_Generic_CSV_Ingestion",
    600,
    {
        "p_source": "WHO",
        "p_dataset": "World Health Data Hub",

        "p_item_code": "FAMILY_PLANNING_MODERN",
        "p_item_name": (
            "Family-planning need satisfied "
            "with modern methods"
        ),

        "p_url": (
            "https://srhdpeuwpubsa.blob.core.windows.net/"
            "whdh/DATADOT/INDICATOR/"
            "8074BD9_ALL_LATEST.csv"
        ),

        "p_file_name": "FAMILY_PLANNING_MODERN.csv",
        "p_target_folder": "Files/Raw",
        "p_run_id": run_id,

        "p_max_retries": 3,
        "p_retry_seconds": 3,
        "p_timeout_seconds": 120
    }
)


print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
