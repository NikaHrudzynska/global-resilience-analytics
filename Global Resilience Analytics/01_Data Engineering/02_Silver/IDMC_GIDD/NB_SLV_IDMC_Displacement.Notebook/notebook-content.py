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
# LOAD BRONZE
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_idmc_displacement"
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
# CLEAN DISPLACEMENT SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.upper("iso3").alias("iso3"),
        F.col("name").alias("country_name"),
        F.col("year").cast("int").alias("year"),

        F.col("conflict_stock_displacement_raw")
            .cast("long")
            .alias("conflict_idp_stock"),

        F.col("conflict_internal_displacements_raw")
            .cast("long")
            .alias("conflict_new_displacements"),

        F.col("disaster_stock_displacement_raw")
            .cast("long")
            .alias("disaster_idp_stock"),

        F.col("disaster_internal_displacements_raw")
            .cast("long")
            .alias("disaster_new_displacements"),

        "source",
        "dataset",
        "run_id"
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
        "iso3",
        "year"
    )
    .distinct()
    .count()
)

null_iso3 = (
    silver_df
    .filter(F.col("iso3").isNull())
    .count()
)

negative_values = (
    silver_df
    .filter(
        (F.col("conflict_idp_stock") < 0)
        | (F.col("conflict_new_displacements") < 0)
        | (F.col("disaster_idp_stock") < 0)
        | (F.col("disaster_new_displacements") < 0)
    )
    .count()
)


print(f"Rows           : {rows:,}")
print(f"Unique keys    : {keys:,}")
print(f"NULL ISO3      : {null_iso3:,}")
print(f"Negative values: {negative_values:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if rows != keys:
    raise ValueError(
        "Duplicate IDMC ISO3 + year keys found"
    )

if null_iso3:
    raise ValueError(
        "NULL IDMC ISO3 codes found"
    )

if negative_values:
    raise ValueError(
        "Negative displacement values found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER DISPLACEMENT
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_idmc_displacement"
    )
)


saved_rows = (
    spark.table(
        "silver_idmc_displacement"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_idmc_displacement row mismatch"
    )


print(
    "silver_idmc_displacement created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
