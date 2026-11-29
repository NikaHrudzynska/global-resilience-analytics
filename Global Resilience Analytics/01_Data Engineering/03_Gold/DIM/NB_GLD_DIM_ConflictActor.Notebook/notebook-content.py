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
TARGET_TABLE = "dbo.dim_conflict_actor"

event_df = spark.table(SOURCE_TABLE)

required = {
    "actor_a_id", "actor_b_id",
    "actor_a", "actor_b"
}

missing = required - set(event_df.columns)

if missing:
    raise ValueError(f"Missing actor columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD CONFLICT ACTOR DIMENSION
# ------------------------------------------------------------

actor_a_df = event_df.select(
    F.col("actor_a_id").cast("long").alias("actor_id"),
    F.trim("actor_a").alias("actor_name")
)

actor_b_df = event_df.select(
    F.col("actor_b_id").cast("long").alias("actor_id"),
    F.trim("actor_b").alias("actor_name")
)

actor_source_df = (
    actor_a_df
    .unionByName(actor_b_df)
    .filter(F.col("actor_id").isNotNull())
)

dim_conflict_actor_df = (
    actor_source_df
    .groupBy("actor_id")
    .agg(
        F.min(
            F.when(
                F.length("actor_name") > 0,
                F.col("actor_name")
            )
        ).alias("actor_name"),

        F.array_sort(
            F.collect_set("actor_name")
        ).alias("actor_name_variants")
    )
    .withColumn(
        "actor_key",
        F.concat(F.lit("UCDP_ACT_"), F.col("actor_id"))
    )
    .withColumn("source_system", F.lit("UCDP"))
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "actor_key",
        "actor_id",
        "actor_name",
        "actor_name_variants",
        "source_system",
        "created_at_utc"
    )
)

print(f"Actors: {dim_conflict_actor_df.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

validation = dim_conflict_actor_df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("actor_id").alias("unique_actors"),
    F.sum(
        F.when(
            F.col("actor_key").isNull()
            | F.col("actor_name").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_values")
).first()

checks = {
    "empty dimension": validation["rows"] == 0,
    "duplicate actor IDs":
        validation["rows"] != validation["unique_actors"],
    "missing actor metadata":
        validation["missing_values"] > 0
}

errors = [k for k, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Conflict actor validation failed: " + "; ".join(errors)
    )

print(f"Validated actors: {validation['rows']:,}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# MERGE AND SUMMARIZE
# ------------------------------------------------------------

if not spark.catalog.tableExists(TARGET_TABLE):
    dim_conflict_actor_df.write.format("delta").saveAsTable(TARGET_TABLE)
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_conflict_actor_df.alias("s"),
            "t.actor_id = s.actor_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    dim_conflict_actor_df.select("actor_id")
    .join(
        spark.table(TARGET_TABLE).select("actor_id"),
        "actor_id",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} actors missing after MERGE")

print("\nDIM CONFLICT ACTOR MERGED")
print(f"Target : {TARGET_TABLE}")
print(f"Actors : {spark.table(TARGET_TABLE).count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
