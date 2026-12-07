# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "68fb4a49-0ed3-4f0e-b219-472d4f685008",
# META       "default_lakehouse_name": "LH_Gold",
# META       "default_lakehouse_workspace_id": "1333b03d-6741-4bb3-a1e8-da2b90f99cab",
# META       "known_lakehouses": [
# META         {
# META           "id": "68fb4a49-0ed3-4f0e-b219-472d4f685008"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ============================================================
# CONFIGURATION
# ============================================================

from datetime import datetime, timezone
from collections import Counter
import time
import uuid

MASTER_RUN_ID = str(uuid.uuid4())
MASTER_STARTED_AT = datetime.now(timezone.utc)

# Maximum execution time per child notebook: 2 hours.
TIMEOUT_SECONDS = 7200

print("GLOBAL RESILIENCE ANALYTICS")
print("ANALYSIS MASTER LOAD")
print(f"Run ID: {MASTER_RUN_ID}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXECUTION ORDER & DEPENDENCIES
# ============================================================

EXPORT_NOTEBOOKS = [
    "NB_ANL_Coverage",
    "NB_ANL_ConflictFertility",
    "NB_ANL_DisplacementFertility",
    "NB_ANL_HealthFertility",
    "NB_ANL_LivingConditionsFertility",
    "NB_ANL_FamilySupportFertility",
    "NB_ANL_IntegratedAnalysis"
]

ANALYSIS_TASKS = [
    ("NB_ANL_Coverage", []),
    ("NB_ANL_Panel", []),
    ("NB_ANL_ConflictFertility", []),
    ("NB_ANL_DisplacementFertility", []),
    ("NB_ANL_HealthFertility", []),
    ("NB_ANL_LivingConditionsFertility", []),
    ("NB_ANL_FamilySupportFertility", []),
    ("NB_ANL_IntegratedAnalysis", []),

    # Publish only after all research exports succeed.
    ("NB_ANL_Results_Publish", EXPORT_NOTEBOOKS)
]

names = [name for name, _ in ANALYSIS_TASKS]

assert len(names) == len(set(names)) == 9

for i, (name, dependencies) in enumerate(ANALYSIS_TASKS):
    assert all(d in names[:i] for d in dependencies), name

print(f"Configured notebooks : {len(ANALYSIS_TASKS)}")
print(f"Required exports     : {len(EXPORT_NOTEBOOKS)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXECUTION & FINAL VALIDATION
# ============================================================

execution_log = []
task_status = {}

for step, (name, dependencies) in enumerate(ANALYSIS_TASKS, 1):

    started = datetime.now(timezone.utc)
    timer = time.perf_counter()

    blocked = [
        d for d in dependencies
        if task_status.get(d) != "SUCCESS"
    ]

    status = "SUCCESS"
    error = None

    if blocked:
        status = "SKIPPED"
        error = "Blocked by: " + ", ".join(blocked)

    else:
        try:
            notebookutils.notebook.run(name, TIMEOUT_SECONDS)
        except Exception as e:
            status = "FAILED"
            error = str(e)[:2000]

    task_status[name] = status

    execution_log.append((
        step,
        name,
        status,
        started.isoformat(),
        round(time.perf_counter() - timer, 2),
        error
    ))

    print(
        f"[{step:02d}/{len(ANALYSIS_TASKS)}] "
        f"{status:7} | {name}"
    )

# ------------------------------------------------------------
# EXECUTION SUMMARY
# ------------------------------------------------------------

log_df = spark.createDataFrame(
    execution_log,
    """
    step INT,
    notebook STRING,
    status STRING,
    started_at_utc STRING,
    duration_seconds DOUBLE,
    error STRING
    """
)

display(log_df.orderBy("step"))

counts = Counter(task_status.values())

duration_min = round(
    (datetime.now(timezone.utc) - MASTER_STARTED_AT)
    .total_seconds() / 60,
    2
)

print("ANALYSIS MASTER LOAD SUMMARY")
print(f"Run ID   : {MASTER_RUN_ID}")
print(f"SUCCESS  : {counts['SUCCESS']}")
print(f"FAILED   : {counts['FAILED']}")
print(f"SKIPPED  : {counts['SKIPPED']}")
print(f"Duration : {duration_min} min")

# ------------------------------------------------------------
# PUBLISHED RESULTS VALIDATION
# ------------------------------------------------------------

if task_status.get("NB_ANL_Results_Publish") == "SUCCESS":

    research_rows = spark.table(
        "dbo.anl_research_results"
    ).count()

    coverage_rows = spark.table(
        "dbo.anl_data_coverage"
    ).count()

    assert research_rows > 0, "Empty research results"
    assert coverage_rows > 0, "Empty coverage results"

    print("PUBLISHED ANALYSIS RESULTS")
    print(f"Research : {research_rows:,}")
    print(f"Coverage : {coverage_rows:,}")
    print(f"Total    : {research_rows + coverage_rows:,}")

# ------------------------------------------------------------
# FINAL STATUS
# ------------------------------------------------------------

if counts["FAILED"] or counts["SKIPPED"]:
    raise RuntimeError(
        f"Analysis Load incomplete: "
        f"{counts['FAILED']} failed, "
        f"{counts['SKIPPED']} skipped."
    )

print("STATUS: ANALYSIS MASTER LOAD SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
