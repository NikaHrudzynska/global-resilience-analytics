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
from pyspark.sql import functions as F
from functools import reduce
import time
import uuid

MASTER_RUN_ID = str(uuid.uuid4())
MASTER_STARTED_AT = datetime.now(timezone.utc)
TIMEOUT_SECONDS = 7200

print(f"GOLD MASTER LOAD | Run ID: {MASTER_RUN_ID}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXECUTION ORDER & DEPENDENCIES
# ============================================================

C = "NB_GLD_DIM_Country"
D = "NB_GLD_DIM_Date"
E = "NB_GLD_DIM_Entity"
I = "NB_GLD_DIM_Indicator"
P = "NB_GLD_DIM_PopulationGroup"

ED = [E, D]
EDI = ED + [I]
EDIP = EDI + [P]

GOLD_TASKS = [
    # DIMENSIONS
    ("NB_GLD_DIM_Country", []),
    ("NB_GLD_DIM_Date", []),
    ("NB_GLD_DIM_Entity", [C]),
    ("NB_GLD_DIM_Indicator", []),
    ("NB_GLD_DIM_Indicator_ResearchMetadata", [I]),
    ("NB_GLD_DIM_PopulationGroup", []),

    # FACTS
    ("NB_GLD_FACT_Fertility", EDI),
    ("NB_GLD_FACT_CountryContext", EDI),
    ("NB_GLD_FACT_Health", EDIP),

    ("NB_GLD_FACT_ConflictEvent", ED),
    ("NB_GLD_FACT_ConflictCountryYear", ["NB_GLD_FACT_ConflictEvent"]),
    ("NB_GLD_DIM_ConflictActor", ["NB_GLD_FACT_ConflictEvent"]),

    ("NB_GLD_FACT_DisplacementCountryYear", ED),
    ("NB_GLD_FACT_DisplacementDemography", ED + [P]),

    ("NB_GLD_FACT_RefugeeCorridor", ED),
    ("NB_GLD_FACT_RefugeeDemography", ED + [P]),

    ("NB_GLD_FACT_FoodSecurity", [E, I]),
    ("NB_GLD_FACT_ParentLabour", EDIP),
    ("NB_GLD_FACT_CarePolicy", [E, I]),
    ("NB_GLD_FACT_Housing", EDI),
    ("NB_GLD_FACT_ChildFamily", EDI),
]

# Source registry depends on all FACT notebooks
FACTS = [n for n, _ in GOLD_TASKS if "NB_GLD_FACT_" in n]

GOLD_TASKS.append(("NB_GLD_DIM_Source", FACTS))

# Validate configuration and execution order
names = [n for n, _ in GOLD_TASKS]

assert len(names) == len(set(names)) == 22

for i, (name, deps) in enumerate(GOLD_TASKS):
    assert all(d in names[:i] for d in deps), name

print(f"Configured notebooks: {len(GOLD_TASKS)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# SEQUENTIAL EXECUTION
# ============================================================

execution_log = []
task_status = {}

for step, (name, dependencies) in enumerate(GOLD_TASKS, 1):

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
        error = "Dependency failed/skipped: " + ", ".join(blocked)

    else:
        try:
            notebookutils.notebook.run(name, TIMEOUT_SECONDS)
        except Exception as e:
            status = "FAILED"
            error = str(e)[:2000]

    duration = round(time.perf_counter() - timer, 2)

    task_status[name] = status

    execution_log.append((
        MASTER_RUN_ID,
        step,
        name,
        status,
        started,
        datetime.now(timezone.utc),
        duration,
        error
    ))

    print(f"[{step:02d}/22] {status:7} | {duration:8.1f}s | {name}")

print("Gold execution cycle completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXECUTION SUMMARY
# ============================================================

schema = """
    master_run_id STRING,
    step INT,
    notebook STRING,
    status STRING,
    started_at_utc TIMESTAMP,
    finished_at_utc TIMESTAMP,
    duration_seconds DOUBLE,
    error STRING
"""

log_df = spark.createDataFrame(execution_log, schema)

display(
    log_df.select(
        "step",
        "notebook",
        "status",
        "duration_seconds",
        "error"
    ).orderBy("step")
)

counts = Counter(task_status.values())

duration_min = round(
    (datetime.now(timezone.utc) - MASTER_STARTED_AT)
    .total_seconds() / 60,
    2
)

print("GOLD MASTER LOAD SUMMARY")
print(f"Run ID   : {MASTER_RUN_ID}")
print(f"Success  : {counts['SUCCESS']}")
print(f"Failed   : {counts['FAILED']}")
print(f"Skipped  : {counts['SKIPPED']}")
print(f"Duration : {duration_min} min")

if counts["FAILED"] or counts["SKIPPED"]:
    raise RuntimeError(
        f"Gold load incomplete: "
        f"{counts['FAILED']} failed, "
        f"{counts['SKIPPED']} skipped."
    )

print("GOLD MASTER LOAD SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# VALIDATION
# ============================================================


# 1. Expected business grains
GRAINS = {
    "dim_country": ["iso3"],
    "dim_date": ["year_key"],
    "dim_entity": ["entity_key"],
    "dim_indicator": ["indicator_key"],
    "dim_population_group": ["population_group_key"],
    "dim_conflict_actor": ["actor_id"],
    "dim_source": ["source_system", "source_dataset"],

    "fact_fertility": ["entity_key", "year_key", "indicator_key"],
    "fact_country_context": ["entity_key", "year_key", "indicator_key"],
    "fact_health": ["entity_key", "year_key", "indicator_key", "population_group_key"],
    "fact_conflict_event": ["event_key"],
    "fact_conflict_country_year": ["entity_key", "year_key"],
    "fact_internal_displacement_country_year": ["entity_key", "year_key"],
    "fact_internal_displacement_demography": ["entity_key", "year_key", "population_group_key"],
    "fact_forced_displacement_corridor": ["origin_iso3", "asylum_iso3", "year_key"],
    "fact_forced_displacement_demography": [
        "origin_iso3", "asylum_iso3", "year_key", "population_group_key"
    ],
    "fact_food_security": ["entity_key", "period", "indicator_key", "population_group"],
    "fact_parent_labour": ["entity_key", "year_key", "indicator_key", "population_group_key"],
    "fact_care_policy": ["entity_key", "reference_year", "indicator_key", "indicator_value_id"],
    "fact_housing": ["geo_key", "year_key", "indicator_key", "affordability_threshold_pct"],
    "fact_child_social_protection": ["entity_key", "year_key", "indicator_key"]
}

DIM_KEYS = {
    "entity_key": "dim_entity",
    "year_key": "dim_date",
    "indicator_key": "dim_indicator",
    "population_group_key": "dim_population_group"
}

# 2. Validate all Gold tables
results = []
total_columns = 0

for name, keys in GRAINS.items():

    df = spark.table(f"dbo.{name}")
    rows = df.count()
    total_columns += len(df.columns)

    duplicates = (
        df.groupBy(*keys)
          .count()
          .filter("count > 1")
          .count()
    )

    # NULL allowed for indicator-specific housing threshold
    required_keys = (
        [k for k in keys if k != "affordability_threshold_pct"]
        if name == "fact_housing"
        else keys
    )

    null_keys = df.filter(
        reduce(
            lambda a, b: a | b,
            [F.col(k).isNull() for k in required_keys]
        )
    ).count()

    # Initialize for every table, including dimensions.
    unmatched = 0

    if name.startswith("fact_"):
        for key, dim in DIM_KEYS.items():
            if key in df.columns:
                ref = spark.table(f"dbo.{dim}").select(key).distinct()
                unmatched += (
                    df.filter(F.col(key).isNotNull())
                      .join(ref, key, "left_anti")
                      .count()
                )

    status = (
        "PASS"
        if rows > 0 and duplicates == 0
        and null_keys == 0 and unmatched == 0
        else "FAIL"
    )

    results.append((
        name, rows, len(df.columns),
        duplicates, null_keys, unmatched, status
    ))

# 3. UCDP reconciliation
events = spark.table("dbo.fact_conflict_event")
annual = spark.table("dbo.fact_conflict_country_year")
silver = spark.table("dbo_1.silver_ucdp_event")

missing_events = (
    silver.select("event_id")
    .join(events.select("event_id"), "event_id", "left_anti")
    .count()
)

event_totals = events.agg(
    F.count("*").alias("events"),
    F.sum("deaths_best").alias("deaths")
).first()

annual_totals = annual.agg(
    F.sum("conflict_event_count").alias("events"),
    F.sum("deaths_best").alias("deaths")
).first()

ucdp_pass = (
    missing_events == 0
    and event_totals["events"] == annual_totals["events"]
    and event_totals["deaths"] == annual_totals["deaths"]
)

# 4. Final report
validation_df = spark.createDataFrame(
    results,
    """
    table STRING,
    rows LONG,
    columns INT,
    duplicates LONG,
    null_keys LONG,
    unmatched_fk LONG,
    status STRING
    """
)

display(validation_df.orderBy("status", "table"))

failures = sum(r[-1] == "FAIL" for r in results)

print("FINAL GOLD VALIDATION")
print(f"Tables          : {len(results)}/21")
print(f"Columns         : {total_columns}/297")
print(f"Table failures  : {failures}")
print(f"UCDP            : {'PASS' if ucdp_pass else 'FAIL'}")

if (
    len(results) == 21
    and total_columns == 297
    and failures == 0
    and ucdp_pass
):
    print("STATUS: GOLD VALIDATION PASSED")
else:
    raise RuntimeError("GOLD VALIDATION FAILED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
