# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9b4dd79e-95ef-45d9-92b5-ca5fff45dcd6",
# META       "default_lakehouse_name": "LH_SILVER",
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
    "LH_Bronze.dbo.bronze_faostat_food_security"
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
# FILTER REQUIRED INDICATORS
# ------------------------------------------------------------

INDICATORS = [
    # Undernourishment
    "210041",    # Total population

    # Moderate or severe food insecurity
    "210091",    # Total population
    "210091F",   # Female adults
    "210091M",   # Male adults

    # Severe food insecurity
    "210401",    # Total population
    "210401F",   # Female adults
    "210401M"    # Male adults
]


silver_df = (
    bronze_df
    .filter(
        F.col("item_code").isin(INDICATORS)
    )
    .filter(
        F.col("element_code") == "6121"
    )
)


print(
    f"Selected rows: {silver_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN FOOD SECURITY SCHEMA
# ------------------------------------------------------------

silver_df = (
    silver_df
    .select(
        F.regexp_replace(
            F.col("area_code_m49"),
            r"[^0-9]",
            ""
        )
        .alias("m49_code"),

        F.col("area")
            .alias("country_name"),

        F.col("year")
            .alias("period"),

        F.regexp_extract(
            F.col("year"),
            r"^(\d{4})",
            1
        )
        .cast("int")
        .alias("period_start"),

        F.regexp_extract(
            F.col("year"),
            r"(\d{4})$",
            1
        )
        .cast("int")
        .alias("period_end"),

        F.col("item_code")
            .alias("indicator_code"),

        F.col("item")
            .alias("indicator_name"),

        F.when(
            F.col("item_code").endswith("F"),
            "Female adults"
        )
        .when(
            F.col("item_code").endswith("M"),
            "Male adults"
        )
        .otherwise(
            "Total population"
        )
        .alias("population_group"),

        F.col("unit"),

        F.regexp_replace(
            F.col("value"),
            r"[<>]",
            ""
        )
        .cast("double")
        .alias("value"),

        "flag",
        "note",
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
# ADD ISO3
# ------------------------------------------------------------

country_ref = (
    spark.table("ref_country")
    .select(
        F.regexp_replace(
            F.col("m49_code"),
            r"[^0-9]",
            ""
        )
        .alias("m49_code"),

        "iso3"
    )
    .filter(
        F.col("iso3").isNotNull()
    )
    .distinct()
)


silver_df = (
    silver_df
    .join(
        F.broadcast(country_ref),
        on="m49_code",
        how="left"
    )
)


mapped = (
    silver_df
    .filter(F.col("iso3").isNotNull())
    .count()
)

unmapped = (
    silver_df
    .filter(F.col("iso3").isNull())
    .count()
)


print(f"Mapped rows  : {mapped:,}")
print(f"Unmapped rows: {unmapped:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# KEEP COUNTRY OBSERVATIONS
# ------------------------------------------------------------

aggregate_rows = (
    silver_df
    .filter(F.col("iso3").isNull())
    .count()
)


silver_df = (
    silver_df
    .filter(
        F.col("iso3").isNotNull()
    )
)


print(f"Country rows  : {silver_df.count():,}")
print(f"Aggregate rows: {aggregate_rows:,}")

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
        "period",
        "indicator_code"
    )
    .distinct()
    .count()
)

negative_values = (
    silver_df
    .filter(
        F.col("value") < 0
    )
    .count()
)

over_100 = (
    silver_df
    .filter(
        F.col("value") > 100
    )
    .count()
)


print(f"Country rows   : {rows:,}")
print(f"Unique keys    : {keys:,}")
print(f"Negative values: {negative_values:,}")
print(f"Values > 100   : {over_100:,}")


if rows != keys:
    raise ValueError(
        "Duplicate FAOSTAT country-period-indicator keys found"
    )

if negative_values:
    raise ValueError(
        "Negative food-security prevalence found"
    )

if over_100:
    raise ValueError(
        "Food-security prevalence above 100 found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER FOOD SECURITY
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_faostat_food_security"
    )
)


saved_rows = (
    spark.table(
        "silver_faostat_food_security"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_faostat_food_security row mismatch"
    )


print(
    "silver_faostat_food_security "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
