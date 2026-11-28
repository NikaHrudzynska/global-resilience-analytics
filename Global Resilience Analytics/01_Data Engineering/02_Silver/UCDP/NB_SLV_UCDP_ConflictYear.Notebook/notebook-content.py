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
# LOAD BRONZE ARMED CONFLICT
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_armed_conflict"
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
# CLEAN CONFLICT-YEAR SCHEMA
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

        F.col("location")
            .alias("location"),

        F.col("side_a_id")
            .cast("long")
            .alias("actor_a_id"),

        F.col("side_a")
            .alias("actor_a"),

        F.col("side_b_id")
            .cast("long")
            .alias("actor_b_id"),

        F.col("side_b")
            .alias("actor_b"),

        F.col("incompatibility")
            .cast("int")
            .alias("incompatibility"),

        F.col("territory_name"),

        F.col("type_of_conflict")
            .cast("int")
            .alias("conflict_type"),

        F.col("intensity_level")
            .cast("int")
            .alias("intensity_level"),

        F.col("cumulative_intensity")
            .cast("int")
            .alias("cumulative_intensity"),

        F.to_date("start_date")
            .alias("start_date"),

        F.to_date("start_date2")
            .alias("start_date2"),

        F.col("ep_end")
            .cast("int")
            .alias("episode_end_flag"),

        F.to_date("ep_end_date")
            .alias("episode_end_date"),

        F.col("gwno_a")
            .alias("gwno_a"),

        F.col("gwno_b")
            .alias("gwno_b"),

        F.col("gwno_loc")
            .alias("gwno_location"),

        F.col("region"),

        F.col("version")
            .alias("dataset_version")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD CONFLICT TYPE
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "conflict_type_name",

        F.when(
            F.col("conflict_type") == 1,
            "Extrasystemic"
        )

        .when(
            F.col("conflict_type") == 2,
            "Interstate"
        )

        .when(
            F.col("conflict_type") == 3,
            "Intrastate"
        )

        .when(
            F.col("conflict_type") == 4,
            "Internationalized intrastate"
        )

        .otherwise("Unknown")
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
        "conflict_id",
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

null_years = (
    silver_df
    .filter(
        F.col("year").isNull()
    )
    .count()
)


print(f"Rows             : {rows:,}")
print(f"Conflict-year keys: {keys:,}")
print(f"NULL conflict IDs : {null_conflicts:,}")
print(f"NULL years        : {null_years:,}")


if rows != keys:
    raise ValueError(
        "Duplicate conflict_id + year keys found"
    )

if null_conflicts:
    raise ValueError(
        "NULL conflict IDs found"
    )

if null_years:
    raise ValueError(
        "NULL conflict years found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER CONFLICT-YEAR
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_conflict_year"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_conflict_year"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_conflict_year row mismatch"
    )


print(
    "silver_ucdp_conflict_year "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
