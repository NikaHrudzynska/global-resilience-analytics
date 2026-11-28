# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9b4dd79e-95ef-45d9-92b5-ca5fff45dcd6",
# META       "default_lakehouse_name": "LH_Silver",
# META       "default_lakehouse_workspace_id": "1333b03d-6741-4bb3-a1e8-da2b90f99cab",
# META       "known_lakehouses": [
# META         {
# META           "id": "9b4dd79e-95ef-45d9-92b5-ca5fff45dcd6"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ------------------------------------------------------------
# IMPORTS AND SETTINGS
# ------------------------------------------------------------

import time

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


TIMEOUT = 3600


print(f"Silver master run: {run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# TASK CONFIGURATION
# ------------------------------------------------------------

TASKS = [

        # ========================================================
    # SHARED COUNTRY REFERENCE
    # ========================================================

    {
        "order": 1,
        "platform": "REFERENCE",
        "task": "Global country reference",
        "notebook": "NB_SLV_Reference_Country"
    },

    # ========================================================
    # WORLD BANK
    # ========================================================

    {
        "order": 10,
        "platform": "WORLD_BANK",
        "task": "World Bank indicators",
        "notebook": "NB_SLV_WorldBank",
        "dependencies": ["NB_SLV_Reference_Country"]
    },

    # ========================================================
    # WHO
    # ========================================================

    {
        "order": 20,
        "platform": "WHO",
        "task": "WHO indicators",
        "notebook": "NB_SLV_WHO",
        "dependencies": ["NB_SLV_Reference_Country"]
    },

    # ========================================================
    # SHARED INDICATOR REFERENCE
    # Must run after World Bank and WHO
    # ========================================================

    {
        "order": 30,
        "platform": "REFERENCE",
        "task": "Global indicator reference",
        "notebook": "NB_SLV_Reference_Indicator",
        "dependencies": [
        "NB_SLV_WorldBank",
        "NB_SLV_WHO"
        ]
    },


    # ========================================================
    # UCDP
    # NB_SLV_UCDP_00_Profile is intentionally excluded.
    # ========================================================

    {
        "order": 30,
        "platform": "UCDP",
        "task": "UCDP country reference",
        "notebook": "NB_SLV_UCDP_Reference_Country"
    },

    {
        "order": 31,
        "platform": "UCDP",
        "task": "Conflict events",
        "notebook": "NB_SLV_UCDP_Event"
    },

    {
        "order": 32,
        "platform": "UCDP",
        "task": "Country-year conflict",
        "notebook": "NB_SLV_UCDP_CountryYear"
    },

    {
        "order": 33,
        "platform": "UCDP",
        "task": "Protest events",
        "notebook": "NB_SLV_UCDP_ProtestEvent"
    },

    {
        "order": 34,
        "platform": "UCDP",
        "task": "Conflict actors",
        "notebook": "NB_SLV_UCDP_Actor"
    },

    {
        "order": 35,
        "platform": "UCDP",
        "task": "Conflict-year",
        "notebook": "NB_SLV_UCDP_ConflictYear"
    },

    {
        "order": 36,
        "platform": "UCDP",
        "task": "Conflict onset",
        "notebook": "NB_SLV_UCDP_Onset"
    },

    {
        "order": 37,
        "platform": "UCDP",
        "task": "Conflict termination",
        "notebook": "NB_SLV_UCDP_Termination"
    },

    {
        "order": 38,
        "platform": "UCDP",
        "task": "External support",
        "notebook": "NB_SLV_UCDP_ExternalSupport"
    },


    # ========================================================
    # IDMC
    # ========================================================

    {
        "order": 40,
        "platform": "IDMC",
        "task": "Internal displacement",
        "notebook": "NB_SLV_IDMC_Displacement"
    },

    {
        "order": 41,
        "platform": "IDMC",
        "task": "Displacement demography",
        "notebook": "NB_SLV_IDMC_Demography"
    },


    # ========================================================
    # UNHCR
    # ========================================================

    {
        "order": 50,
        "platform": "UNHCR",
        "task": "Forced displacement",
        "notebook": "NB_SLV_UNHCR_Population"
    },

    {
        "order": 51,
        "platform": "UNHCR",
        "task": "Refugee demography",
        "notebook": "NB_SLV_UNHCR_Demography"
    },


    # ========================================================
    # FAOSTAT
    # ========================================================

    {
        "order": 60,
        "platform": "FAOSTAT",
        "task": "Food security",
        "notebook": "NB_SLV_FAOSTAT_FoodSecurity"
    },


    # ========================================================
    # ILOSTAT
    # ========================================================

    {
        "order": 70,
        "platform": "ILOSTAT",
        "task": "Parent labour participation",
        "notebook": "NB_SLV_ILOSTAT_ParentLabour"
    },


    # ========================================================
    # ILO GLOBAL CARE POLICY
    # ========================================================

    {
        "order": 80,
        "platform": "ILOCARE",
        "task": "Care policy",
        "notebook": "NB_SLV_ILOCARE_CarePolicy"
    },


    # ========================================================
    # UNICEF
    # ========================================================

    {
        "order": 90,
        "platform": "UNICEF",
        "task": "Child social protection",
        "notebook": (
            "NB_SLV_UNICEF_ChildSocialProtection"
        )
    },


    # ========================================================
    # UN-HABITAT
    # ========================================================

    {
        "order": 100,
        "platform": "UNHABITAT",
        "task": "Housing",
        "notebook": "NB_SLV_UNHABITAT_Housing"
    }
]


TASKS = sorted(
    TASKS,
    key=lambda task: task["order"]
)


if not TASKS:
    raise ValueError(
        "No Silver tasks configured"
    )


print(f"Configured Silver tasks: {len(TASKS)}")


for task in TASKS:

    print(
        f"{task['order']:03d} | "
        f"{task['platform']:<12} | "
        f"{task['task']}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RUN ALL TASKS
# ------------------------------------------------------------

results = []


for task in TASKS:

    started_at = datetime.now(
        timezone.utc
    )

    start_time = time.time()


    print(
        f"START | "
        f"{task['platform']} | "
        f"{task['task']}"
    )


    try:

        notebookutils.notebook.run(
            task["notebook"],
            TIMEOUT
        )

        status = "SUCCESS"
        error_message = ""


    except Exception as error:

        status = "FAILED"

        error_message = (
            str(error)[:4000]
        )


    duration_seconds = round(
        time.time() - start_time,
        2
    )


    results.append({
        "master_run_id": str(run_id),
        "run_order": int(task["order"]),
        "platform": str(task["platform"]),
        "task": str(task["task"]),
        "notebook": str(task["notebook"]),
        "status": status,
        "duration_seconds": float(
            duration_seconds
        ),
        "started_at_utc": started_at,
        "finished_at_utc": datetime.now(
            timezone.utc
        ),
        "error_message": error_message
    })


    print(
        f"{status} | "
        f"{task['platform']} | "
        f"{task['task']} | "
        f"{duration_seconds}s"
    )


    if error_message:

        print(error_message)

        print(
            "Continuing to next Silver task..."
        )


print("All Silver tasks attempted")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# LOG AND SUMMARIZE
# ------------------------------------------------------------

log_schema = T.StructType([
    T.StructField(
        "master_run_id",
        T.StringType(),
        False
    ),
    T.StructField(
        "run_order",
        T.IntegerType(),
        False
    ),
    T.StructField(
        "platform",
        T.StringType(),
        False
    ),
    T.StructField(
        "task",
        T.StringType(),
        False
    ),
    T.StructField(
        "notebook",
        T.StringType(),
        False
    ),
    T.StructField(
        "status",
        T.StringType(),
        False
    ),
    T.StructField(
        "duration_seconds",
        T.DoubleType(),
        False
    ),
    T.StructField(
        "started_at_utc",
        T.TimestampType(),
        False
    ),
    T.StructField(
        "finished_at_utc",
        T.TimestampType(),
        False
    ),
    T.StructField(
        "error_message",
        T.StringType(),
        False
    )
])


run_log_df = spark.createDataFrame(
    results,
    schema=log_schema
)


platform_df = (
    run_log_df

    .groupBy("platform")

    .agg(
        F.count("*")
        .alias("tasks"),

        F.sum(
            F.when(
                F.col("status") == "SUCCESS",
                1
            )
            .otherwise(0)
        )
        .alias("successful"),

        F.round(
            F.sum("duration_seconds"),
            2
        )
        .alias("duration_seconds")
    )

    .withColumn(
        "failed",
        F.col("tasks")
        - F.col("successful")
    )

    .withColumn(
        "status",
        F.when(
            F.col("failed") == 0,
            "SUCCESS"
        )
        .when(
            F.col("successful") == 0,
            "FAILED"
        )
        .otherwise(
            "PARTIAL_SUCCESS"
        )
    )
)


logged_at = datetime.now(
    timezone.utc
)


(
    run_log_df

    .withColumn(
        "logged_at_utc",
        F.lit(logged_at)
    )

    .write
    .format("delta")
    .mode("append")
    .option(
        "mergeSchema",
        "true"
    )
    .saveAsTable(
        "silver_master_task_log"
    )
)


(
    platform_df

    .withColumn(
        "master_run_id",
        F.lit(run_id)
    )

    .withColumn(
        "logged_at_utc",
        F.lit(logged_at)
    )

    .write
    .format("delta")
    .mode("append")
    .option(
        "mergeSchema",
        "true"
    )
    .saveAsTable(
        "silver_master_platform_log"
    )
)


display(
    platform_df
    .orderBy("platform")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FINAL STATUS
# ------------------------------------------------------------

failed_results = [
    result
    for result in results
    if result["status"] == "FAILED"
]


if failed_results:

    print(
        f"Failed tasks: "
        f"{len(failed_results)}"
    )

    display(
        run_log_df

        .filter(
            F.col("status") == "FAILED"
        )

        .select(
            "platform",
            "task",
            "notebook",
            "error_message"
        )

        .orderBy(
            "run_order"
        )
    )


platform_rows = (
    platform_df
    .select(
        "platform",
        "status"
    )
    .collect()
)


platform_success = sum(
    row["status"] == "SUCCESS"
    for row in platform_rows
)

platform_partial = sum(
    row["status"] == "PARTIAL_SUCCESS"
    for row in platform_rows
)

platform_failed = sum(
    row["status"] == "FAILED"
    for row in platform_rows
)


successful_tasks = (
    len(results)
    - len(failed_results)
)


overall_status = (
    "SUCCESS"
    if not failed_results
    else "PARTIAL_SUCCESS"
)


print("=" * 60)
print("SILVER MASTER LOAD COMPLETE")
print("=" * 60)

print(f"Run ID : {run_id}")
print(f"Status : {overall_status}")

print(
    f"Tasks  : "
    f"{successful_tasks}/"
    f"{len(results)} successful"
)

print(
    f"Platforms: "
    f"{platform_success} successful | "
    f"{platform_partial} partial | "
    f"{platform_failed} failed"
)


if failed_results:

    print(
        "Failed tasks did not stop "
        "the remaining Silver loads."
    )

    print(
        "Details saved in "
        "silver_master_task_log."
    )

else:

    print(
        "All Silver tables "
        "loaded successfully."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
