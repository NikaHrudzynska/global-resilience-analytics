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

# ------------------------------------------------------------
# SETTINGS AND READ
# ------------------------------------------------------------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

SOURCE_TABLE = "dbo.fact_conflict_event"
TARGET_TABLE = "dbo.fact_conflict_country_year"

event_df = spark.table(SOURCE_TABLE)

DEATH_COLUMNS = [
    "deaths_best",
    "deaths_low",
    "deaths_high",
    "deaths_a",
    "deaths_b",
    "civilian_deaths",
    "unknown_deaths"
]

required = {
    "event_key",
    "entity_key",
    "year_key",
    "conflict_id",
    "dyad_id",
    "type_of_violence",
    "non_ordered_fatality_bounds",
    *DEATH_COLUMNS
}

missing = required - set(event_df.columns)

if missing:
    raise ValueError(f"Missing event columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD CONFLICT COUNTRY-YEAR FACT
# ------------------------------------------------------------

aggregations = [
    F.count("*").alias("conflict_event_count"),
    F.countDistinct("conflict_id").alias("active_conflict_count"),
    F.countDistinct("dyad_id").alias("active_dyad_count")
]

aggregations += [
    F.sum(
        F.when(F.col("type_of_violence") == code, 1)
        .otherwise(0)
    ).alias(name)
    for code, name in [
        (1, "state_based_event_count"),
        (2, "non_state_event_count"),
        (3, "one_sided_event_count")
    ]
]

aggregations += [
    F.sum(F.coalesce(F.col(c), F.lit(0)))
    .cast("long")
    .alias(
        "actor_a_deaths" if c == "deaths_a"
        else "actor_b_deaths" if c == "deaths_b"
        else c
    )
    for c in DEATH_COLUMNS
]

aggregations.append(
    F.sum(
        F.when(
            F.col("non_ordered_fatality_bounds"), 1
        ).otherwise(0)
    ).alias("events_with_non_ordered_bounds")
)

fact_conflict_country_year_df = (
    event_df
    .groupBy("entity_key", "year_key")
    .agg(*aggregations)
    .withColumn("conflict_active_flag", F.lit(True))
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::", F.lit("FCY"),
            "entity_key", "year_key"
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
)

print(
    f"Country-year observations: "
    f"{fact_conflict_country_year_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

source_check = event_df.agg(
    F.count("*").alias("events"),
    F.sum(F.coalesce(F.col("deaths_best"), F.lit(0)))
        .alias("deaths"),
    F.sum(
        F.when(F.col("non_ordered_fatality_bounds"), 1)
        .otherwise(0)
    ).alias("bounds")
).first()

validation = fact_conflict_country_year_df.agg(
    F.count("*").alias("rows"),
    F.countDistinct(
        F.struct("entity_key", "year_key")
    ).alias("grain"),
    F.countDistinct("entity_key").alias("entities"),
    F.countDistinct("year_key").alias("years"),
    F.min("year_key").alias("min_year"),
    F.max("year_key").alias("max_year"),
    F.sum("conflict_event_count").alias("events"),
    F.sum("deaths_best").alias("deaths"),
    F.sum("events_with_non_ordered_bounds").alias("bounds")
).first()

checks = {
    "empty fact": validation["rows"] == 0,
    "duplicate grain": validation["rows"] != validation["grain"],
    "event mismatch": validation["events"] != source_check["events"],
    "fatality mismatch": validation["deaths"] != source_check["deaths"],
    "bounds mismatch": validation["bounds"] != source_check["bounds"]
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Conflict country-year validation failed: "
        + "; ".join(errors)
    )

print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Years: {validation['years']} | "
    f"Coverage: {validation['min_year']}-{validation['max_year']}"
)

print(
    f"Events: {validation['events']:,} | "
    f"Deaths: {validation['deaths']:,} | "
    f"Bounds flags: {validation['bounds']:,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# MERGE AND SUMMARIZE
# ------------------------------------------------------------

MERGE_KEYS = ["entity_key", "year_key"]

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_conflict_country_year_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_conflict_country_year_df.alias("s"),
            """
            t.entity_key = s.entity_key
            AND t.year_key = s.year_key
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    fact_conflict_country_year_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} country-year observations missing after MERGE"
    )

print("FACT CONFLICT COUNTRY YEAR MERGED")
print(f"Target      : {TARGET_TABLE}")
print(f"Source rows : {validation['rows']:,}")
print(f"Target rows : {spark.table(TARGET_TABLE).count():,}")
print(f"Entities    : {validation['entities']:,}")
print(f"Years       : {validation['years']}")
print(
    f"Coverage    : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
