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
# IMPORTS AND SETTINGS
# ------------------------------------------------------------

import time

from datetime import datetime, timezone
from pyspark.sql import functions as F


run_id = (
    datetime.now(timezone.utc)
    .strftime("%Y%m%d_%H%M%S")
)


TIMEOUT = 3600


print(f"Bronze master run: {run_id}")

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
    # WB, WHO, and UCDP load their 'LOAD ALL' Notebooks
    # ========================================================

    {
        "order": 10,
        "platform": "WB",
        "task": "World Bank full load",
        "notebook": "NB_BRZ_WB_Load_All"
    },

    {
        "order": 20,
        "platform": "WHO",
        "task": "WHO full load",
        "notebook": "NB_BRZ_WHO_Load_All"
    },

    {
        "order": 30,
        "platform": "UCDP",
        "task": "UCDP full load",
        "notebook": "NB_BRZ_UCDP_Load_All"
    },


    # ========================================================
    # IDMC
    # One notebook creates:
    # bronze_idmc_displacement
    # bronze_idmc_displacement_demography
    # ========================================================

    {
        "order": 40,
        "platform": "IDMC",
        "task": "Displacement and demography",
        "notebook": "NB_BRZ_IDMC_Displacement"
    },


    # ========================================================
    # UNHCR
    # Independent source notebooks
    # ========================================================

    {
        "order": 50,
        "platform": "UNHCR",
        "task": "Population",
        "notebook": "NB_BRZ_UNHCR_Population"
    },

    {
        "order": 51,
        "platform": "UNHCR",
        "task": "Demography",
        "notebook": "NB_BRZ_UNHCR_Demography"
    },


    # ========================================================
    # FAOSTAT
    # ========================================================

    {
        "order": 60,
        "platform": "FAOSTAT",
        "task": "Food security",
        "notebook": "NB_BRZ_FAOSTAT_FoodSecurity"
    },


    # ========================================================
    # ILOSTAT
    # ========================================================

    {
        "order": 70,
        "platform": "ILOSTAT",
        "task": "Parent labour",
        "notebook": "NB_BRZ_ILOSTAT_ParentLabour"
    },


    # ========================================================
    # ILO GLOBAL CARE
    # Notebook internally downloads/loops through all 6 selected care topics.
    # ========================================================

    {
        "order": 80,
        "platform": "ILOCARE",
        "task": "Care policy",
        "notebook": "NB_BRZ_ILOCARE_CarePolicy"
    },


    # ========================================================
    # UNICEF
    # ========================================================

    {
        "order": 90,
        "platform": "UNICEF",
        "task": "Child social protection",
        "notebook": (
            "NB_BRZ_UNICEF_ChildSocialProtection"
        )
    },


    # ========================================================
    # UN-HABITAT
    # ========================================================

    {
        "order": 100,
        "platform": "UNHABITAT",
        "task": "Housing",
        "notebook": "NB_BRZ_UNHABITAT_Housing"
    }
]



TASKS = sorted(
    TASKS,
    key=lambda x: x["order"]
)


print(f"Configured Bronze tasks: {len(TASKS)}")


for task in TASKS:

    print(
        f"{task['order']:03d} | "
        f"{task['platform']:<10} | "
        f"{task['task']}"
    )

if not TASKS:
    raise ValueError(
        "No Bronze tasks configured"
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

    started_at = datetime.now(timezone.utc)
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
        error_message = str(error)[:4000]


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
        f"{duration_seconds}s"
    )


    if error_message:

        print(error_message)
        print("Continuing...")


print("All Bronze tasks attempted")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# LOG AND SUMMARIZE
# ------------------------------------------------------------

from pyspark.sql import types as T


# Explicit schema prevents Spark inference errors
log_schema = T.StructType([
    T.StructField("master_run_id", T.StringType(), False),
    T.StructField("run_order", T.IntegerType(), False),
    T.StructField("platform", T.StringType(), False),
    T.StructField("task", T.StringType(), False),
    T.StructField("notebook", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("duration_seconds", T.DoubleType(), False),
    T.StructField("started_at_utc", T.TimestampType(), False),
    T.StructField("finished_at_utc", T.TimestampType(), False),
    T.StructField("error_message", T.StringType(), True)
])


run_log_df = spark.createDataFrame(
    results,
    schema=log_schema
)


# Platform-level status
platform_df = (
    run_log_df
    .groupBy("platform")
    .agg(
        F.count("*").alias("tasks"),
        F.sum(
            F.when(
                F.col("status") == "SUCCESS",
                1
            ).otherwise(0)
        ).alias("successful"),
        F.round(
            F.sum("duration_seconds"),
            2
        ).alias("duration_seconds")
    )
    .withColumn(
        "failed",
        F.col("tasks") - F.col("successful")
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


logged_at = datetime.now(timezone.utc)


# Save task-level history
(
    run_log_df
    .withColumn(
        "logged_at_utc",
        F.lit(logged_at)
    )
    .write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(
        "bronze_master_task_log"
    )
)


# Save platform-level history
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
    .option("mergeSchema", "true")
    .saveAsTable(
        "bronze_master_platform_log"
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
    row
    for row in results
    if row["status"] == "FAILED"
]


successful_tasks = (
    len(results)
    - len(failed_results)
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


overall_status = (
    "SUCCESS"
    if not failed_results
    else "PARTIAL_SUCCESS"
)


# Show failures only when they exist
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


# Final run summary
print("=" * 60)
print("BRONZE MASTER LOAD COMPLETE")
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
        "the remaining Bronze loads."
    )

    print(
        "Error details saved in "
        "bronze_master_task_log."
    )

else:

    print(
        "All Bronze sources "
        "loaded successfully."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
