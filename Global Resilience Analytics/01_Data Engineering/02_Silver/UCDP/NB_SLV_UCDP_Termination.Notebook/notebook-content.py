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
# LOAD BRONZE TERMINATION
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_termination"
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
# CLEAN TERMINATION SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("conflict_id")
            .cast("long")
            .alias("conflict_id"),

        F.col("year")
            .cast("int")
            .alias("year"),

        F.col("type_of_conflict")
            .cast("int")
            .alias("conflict_type"),

        F.col("c_epid")
            .cast("long")
            .alias("episode_id"),

        F.col("c_epno")
            .cast("int")
            .alias("episode_number"),

        F.col("c_epterm")
            .cast("int")
            .alias("termination_flag"),

        F.col("c_outcome")
            .cast("int")
            .alias("outcome_code"),

        F.col("c_ep_startyear")
            .cast("int")
            .alias("episode_start_year"),

        F.col("c_ep_endyear")
            .cast("int")
            .alias("episode_end_year"),

        F.col("c_ependdate")
            .alias("episode_end_date"),

        F.col("c_ependprec")
            .cast("int")
            .alias("episode_end_precision"),

        F.col("c_ep_durcount")
            .cast("int")
            .alias("duration_count"),

        F.col("c_ep_dur")
            .cast("int")
            .alias("duration_years"),

        F.col("location"),

        F.col("side_a_id")
            .cast("long")
            .alias("actor_a_id"),

        F.col("side_b_id")
            .cast("long")
            .alias("actor_b_id")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD TERMINATION STATUS
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "terminated",
        F.col("termination_flag") == 1
    )

    .withColumn(
        "episode_end_date",
        F.to_date("episode_end_date")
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

keys = (
    silver_df
    .select(
        "episode_id",
        "year"
    )
    .distinct()
    .count()
)

null_conflicts = (
    silver_df
    .filter(
        F.col("conflict_id").isNull()
    )
    .count()
)

null_episodes = (
    silver_df
    .filter(
        F.col("episode_id").isNull()
    )
    .count()
)

invalid_duration = (
    silver_df
    .filter(
        F.col("duration_years") < 0
    )
    .count()
)


print(f"Rows             : {rows:,}")
print(f"Unique keys      : {keys:,}")
print(f"NULL conflict IDs: {null_conflicts:,}")
print(f"NULL episode IDs : {null_episodes:,}")
print(f"Invalid duration : {invalid_duration:,}")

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
    .distinct()
    .join(
        conflicts,
        on="conflict_id",
        how="left_anti"
    )
)


unmatched = unmatched_df.count()


print(
    f"Termination conflicts not in "
    f"ConflictYear: {unmatched:,}"
)


display(
    unmatched_df
    .orderBy("conflict_id")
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

conflict_ids = (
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
        conflict_ids,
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
# SAVE SILVER TERMINATION
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_termination"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_termination"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_termination row mismatch"
    )


print(
    "silver_ucdp_termination "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
