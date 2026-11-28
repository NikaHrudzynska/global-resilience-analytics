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
    "LH_Bronze.dbo.bronze_idmc_displacement_demography"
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
# CLEAN DEMOGRAPHY SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.upper("iso3").alias("iso3"),
        F.col("country").alias("country_name"),
        F.col("year").cast("int").alias("year"),

        F.col("sex"),
        F.col("cause"),

        F.col("0_4")
            .cast("long")
            .alias("age_0_4"),

        F.col("5_11")
            .cast("long")
            .alias("age_5_11"),

        F.col("12_17")
            .cast("long")
            .alias("age_12_17"),

        F.col("18_59")
            .cast("long")
            .alias("age_18_59"),

        F.col("60")
            .cast("long")
            .alias("age_60_plus"),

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
# ADD DEMOGRAPHIC TOTAL
# ------------------------------------------------------------

age_columns = [
    "age_0_4",
    "age_5_11",
    "age_12_17",
    "age_18_59",
    "age_60_plus"
]


silver_df = (
    silver_df
    .withColumn(
        "displaced_population",
        sum(
            F.coalesce(
                F.col(column),
                F.lit(0)
            )
            for column in age_columns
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

keys = (
    silver_df
    .select(
        "iso3",
        "year",
        "sex",
        "cause"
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
        F.col("displaced_population") < 0
    )
    .count()
)


print(f"Rows           : {rows:,}")
print(f"Unique keys    : {keys:,}")
print(f"NULL ISO3      : {null_iso3:,}")
print(f"Negative values: {negative_values:,}")


if rows != keys:
    raise ValueError(
        "Duplicate IDMC demographic keys found"
    )

if null_iso3:
    raise ValueError(
        "NULL IDMC demographic ISO3 codes found"
    )

if negative_values:
    raise ValueError(
        "Negative IDMC demographic values found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER DEMOGRAPHY
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_idmc_displacement_demography"
    )
)


saved_rows = (
    spark.table(
        "silver_idmc_displacement_demography"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_idmc_displacement_demography row mismatch"
    )


print(
    "silver_idmc_displacement_demography "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
