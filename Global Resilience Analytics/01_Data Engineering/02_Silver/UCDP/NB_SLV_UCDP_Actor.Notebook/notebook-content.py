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
# LOAD BRONZE ACTOR
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_actor"
)


print(
    f"Bronze actor rows: "
    f"{bronze_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN ACTOR SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("ActorId")
            .cast("long")
            .alias("actor_id"),

        F.col("NameData")
            .alias("actor_name"),

        F.col("NewName")
            .alias("new_name"),

        F.col("Org")
            .cast("int")
            .alias("organization_type"),

        F.col("PrimaryParty")
            .cast("int")
            .alias("primary_party"),

        F.col("ConflictId")
            .alias("conflict_ids"),

        F.col("DyadId")
            .alias("dyad_ids"),

        F.col("GWNOLoc")
            .alias("gwno_locations")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD ACTOR DISPLAY NAME
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "actor_display_name",
        F.coalesce(
            F.col("new_name"),
            F.col("actor_name")
        )
    )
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

rows = silver_df.count()

null_ids = (
    silver_df
    .filter(F.col("actor_id").isNull())
    .count()
)

duplicate_ids = (
    silver_df
    .filter(F.col("actor_id").isNotNull())
    .groupBy("actor_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)


print(f"Rows          : {rows:,}")
print(f"NULL actor IDs: {null_ids:,}")
print(f"Duplicate IDs : {duplicate_ids:,}")


if duplicate_ids:
    raise ValueError(
        "Duplicate non-null UCDP actor IDs found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK NULL ACTORS
# ------------------------------------------------------------

display(
    bronze_df
    .filter(F.col("ActorId").isNull())
    .limit(100)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK DUPLICATE ACTOR IDS
# ------------------------------------------------------------

display(
    silver_df
    .filter(F.col("actor_id").isNotNull())
    .groupBy("actor_id")
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.desc("count"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# REMOVE EMPTY ACTOR ROWS
# ------------------------------------------------------------

silver_df = (
    silver_df
    .filter(
        F.col("actor_id").isNotNull()
    )
)


print(
    f"Valid actor rows: "
    f"{silver_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FINAL VALIDATION
# ------------------------------------------------------------

rows = silver_df.count()

unique_actors = (
    silver_df
    .select("actor_id")
    .distinct()
    .count()
)

null_ids = (
    silver_df
    .filter(F.col("actor_id").isNull())
    .count()
)


print(f"Rows          : {rows:,}")
print(f"Unique actors : {unique_actors:,}")
print(f"NULL IDs      : {null_ids:,}")


if rows != unique_actors:
    raise ValueError(
        "Duplicate actor IDs remain"
    )

if null_ids:
    raise ValueError(
        "NULL actor IDs remain"
    )


print("Actor validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER ACTOR
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_actor"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_actor"
    )
    .count()
)


print(f"Source valid rows: {rows:,}")
print(f"Saved rows       : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_actor row mismatch"
    )


print(
    "silver_ucdp_actor created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
