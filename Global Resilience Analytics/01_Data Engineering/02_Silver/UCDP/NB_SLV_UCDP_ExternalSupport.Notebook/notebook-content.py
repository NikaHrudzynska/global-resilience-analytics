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
# LOAD BRONZE EXTERNAL SUPPORT
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_external_support"
)


print(
    f"Bronze rows: {bronze_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN EXTERNAL SUPPORT SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("id").cast("long")
            .alias("support_record_id"),

        F.col("year").cast("int")
            .alias("year"),

        F.col("conflict_id").cast("long")
            .alias("conflict_id"),

        F.col("dyad_id").cast("long")
            .alias("dyad_id"),

        F.col("side_a_id").cast("long")
            .alias("actor_a_id"),

        F.col("side_a")
            .alias("actor_a"),

        F.col("side_b_id").cast("long")
            .alias("actor_b_id"),

        F.col("side_b")
            .alias("actor_b"),

        F.col("location"),

        "gwno_a",
        "country_a",
        "gwno_b",
        "country_b",

        F.col("civil").cast("int")
            .alias("civil_conflict"),

        F.col("active").cast("int")
            .alias("active_conflict"),

        # Keep as strings: can contain multiple supporters
        F.col("ext_id")
            .alias("external_actor_ids"),

        F.col("ext_name")
            .alias("external_actor_names"),

        F.col("ext_nonstate").cast("int")
            .alias("external_nonstate"),

        F.col("ext_sup").cast("int")
            .alias("external_support_flag"),

        F.col("ext_count").cast("int")
            .alias("external_support_count"),

        F.col("ext_sum").cast("int")
            .alias("external_support_sum")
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

unique_records = (
    silver_df
    .select("support_record_id")
    .distinct()
    .count()
)

null_ids = (
    silver_df
    .filter(
        F.col("support_record_id").isNull()
    )
    .count()
)

null_dyads = (
    silver_df
    .filter(
        F.col("dyad_id").isNull()
    )
    .count()
)

invalid_counts = (
    silver_df
    .filter(
        (F.col("external_support_count") < 0)
        |
        (F.col("external_support_sum") < 0)
    )
    .count()
)


print(f"Rows           : {rows:,}")
print(f"Unique records : {unique_records:,}")
print(f"NULL IDs       : {null_ids:,}")
print(f"NULL dyads     : {null_dyads:,}")
print(f"Invalid counts : {invalid_counts:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK DYAD-YEAR GRAIN
# ------------------------------------------------------------

duplicate_keys = (
    silver_df
    .groupBy(
        "dyad_id",
        "year"
    )
    .count()
    .filter(
        F.col("count") > 1
    )
)


print(
    f"Duplicate dyad-year keys: "
    f"{duplicate_keys.count():,}"
)


display(
    duplicate_keys
    .orderBy(F.desc("count"))
    .limit(30)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK CONFLICT COVERAGE
# ------------------------------------------------------------

conflicts = (
    spark.table(
        "silver_ucdp_conflict_year"
    )
    .select("conflict_id")
    .distinct()
)


unmatched_df = (
    silver_df
    .select("conflict_id")
    .filter(
        F.col("conflict_id").isNotNull()
    )
    .distinct()

    .join(
        conflicts,
        on="conflict_id",
        how="left_anti"
    )
)


print(
    f"External-support conflicts not in "
    f"ConflictYear: {unmatched_df.count():,}"
)


display(
    unmatched_df
    .orderBy("conflict_id")
    .limit(30)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD CONFLICT MATCH FLAG
# ------------------------------------------------------------

conflicts = (
    spark.table("silver_ucdp_conflict_year")
    .select("conflict_id")
    .distinct()
    .withColumn(
        "conflict_year_match",
        F.lit(True)
    )
)


silver_df = (
    silver_df
    .join(
        conflicts,
        on="conflict_id",
        how="left"
    )
    .withColumn(
        "conflict_year_match",
        F.coalesce(
            F.col("conflict_year_match"),
            F.lit(False)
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
# SAVE SILVER EXTERNAL SUPPORT
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_external_support"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_external_support"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_external_support row mismatch"
    )


print(
    "silver_ucdp_external_support "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
