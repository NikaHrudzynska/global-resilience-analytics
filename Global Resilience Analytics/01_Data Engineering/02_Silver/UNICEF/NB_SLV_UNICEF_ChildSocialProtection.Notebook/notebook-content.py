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
    "LH_Bronze.dbo.bronze_unicef_child_social_protection"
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
# CLEAN SOCIAL PROTECTION SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.upper(
            F.trim("ref_area")
        ).alias("iso3"),

        F.col("time_period")
            .cast("int")
            .alias("year"),

        F.col("indicator")
            .alias("indicator_code"),

        F.col("obs_value")
            .cast("double")
            .alias(
                "child_social_protection_coverage_pct"
            ),

        F.col("unit_measure")
            .alias("unit"),

        F.col("obs_status")
            .alias("observation_status"),

        F.col("data_source"),

        F.col("obs_footnote")
            .alias("observation_footnote"),

        "portal_indicator_code",
        "sdmx_indicator_code",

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
# VALIDATE GEOGRAPHIES
# ------------------------------------------------------------

ref_country = (
    spark.table("ref_country")
    .select("iso3")
    .distinct()
)


silver_df = (
    silver_df
    .join(
        F.broadcast(
            ref_country.withColumn(
                "is_standard_country",
                F.lit(True)
            )
        ),
        on="iso3",
        how="left"
    )

    .withColumn(
        "is_standard_country",
        F.coalesce(
            F.col("is_standard_country"),
            F.lit(False)
        )
    )
)


countries = (
    silver_df
    .filter(
        F.col("is_standard_country")
    )
    .count()
)

aggregates = (
    silver_df
    .filter(
        ~F.col("is_standard_country")
    )
    .count()
)


print(f"Country rows  : {countries:,}")
print(f"Other rows    : {aggregates:,}")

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
        "indicator_code"
    )
    .distinct()
    .count()
)

invalid_values = (
    silver_df
    .filter(
        (
            F.col(
                "child_social_protection_coverage_pct"
            ) < 0
        )
        |
        (
            F.col(
                "child_social_protection_coverage_pct"
            ) > 100
        )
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


print(f"Rows          : {rows:,}")
print(f"Unique keys   : {keys:,}")
print(f"Invalid values: {invalid_values:,}")
print(f"NULL years    : {null_years:,}")


if rows != keys:
    raise ValueError(
        "Duplicate UNICEF "
        "country-year-indicator keys found"
    )

if invalid_values:
    raise ValueError(
        "UNICEF social protection "
        "value outside 0-100"
    )

if null_years:
    raise ValueError(
        "NULL UNICEF reference years found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER SOCIAL PROTECTION
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(
        "silver_unicef_child_social_protection"
    )
)


saved_rows = (
    spark.table(
        "silver_unicef_child_social_protection"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_unicef_child_social_protection "
        "row mismatch"
    )


print(
    "silver_unicef_child_social_protection "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
