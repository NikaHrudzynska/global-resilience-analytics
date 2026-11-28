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
    "LH_Bronze.dbo.bronze_unhcr_population"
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
# CLEAN POPULATION SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.upper("coo_iso")
            .alias("origin_iso3"),

        F.col("coo_name")
            .alias("origin_name"),

        F.upper("coa_iso")
            .alias("asylum_iso3"),

        F.col("coa_name")
            .alias("asylum_name"),

        F.col("year")
            .cast("int")
            .alias("year"),

        F.col("refugees")
            .cast("long")
            .alias("refugees"),

        F.col("asylum_seekers")
            .cast("long")
            .alias("asylum_seekers"),

        F.col("oip")
            .cast("long")
            .alias("other_international_protection"),

        F.col("returned_refugees")
            .cast("long")
            .alias("returned_refugees"),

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
# ADD FORCED DISPLACEMENT TOTAL
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "forced_displacement_total",

        F.coalesce(
            F.col("refugees"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("asylum_seekers"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("other_international_protection"),
            F.lit(0)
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
        "origin_iso3",
        "asylum_iso3",
        "year"
    )
    .distinct()
    .count()
)

null_origin = (
    silver_df
    .filter(
        F.col("origin_iso3").isNull()
    )
    .count()
)

null_asylum = (
    silver_df
    .filter(
        F.col("asylum_iso3").isNull()
    )
    .count()
)

negative_values = (
    silver_df
    .filter(
        (F.col("refugees") < 0)
        | (F.col("asylum_seekers") < 0)
        | (F.col("other_international_protection") < 0)
        | (F.col("returned_refugees") < 0)
    )
    .count()
)


print(f"Rows          : {rows:,}")
print(f"Unique keys   : {keys:,}")
print(f"NULL origin   : {null_origin:,}")
print(f"NULL asylum   : {null_asylum:,}")
print(f"Negative values: {negative_values:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK BUSINESS GRAIN
# ------------------------------------------------------------

duplicates_df = (
    silver_df
    .groupBy(
        "origin_iso3",
        "asylum_iso3",
        "year"
    )
    .count()
    .filter(
        F.col("count") > 1
    )
)


duplicate_keys = duplicates_df.count()


print(
    f"Duplicate origin-asylum-year keys: "
    f"{duplicate_keys:,}"
)


display(
    duplicates_df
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
# CHECK GEOGRAPHIES
# ------------------------------------------------------------

origin_codes = (
    silver_df
    .select(
        F.col("origin_iso3")
            .alias("iso3")
    )
    .filter(
        F.col("iso3").isNotNull()
    )
    .distinct()
)


asylum_codes = (
    silver_df
    .select(
        F.col("asylum_iso3")
            .alias("iso3")
    )
    .filter(
        F.col("iso3").isNotNull()
    )
    .distinct()
)


ref_country = (
    spark.table("ref_country")
    .select("iso3")
    .distinct()
)


unmapped = (
    origin_codes
    .union(asylum_codes)
    .distinct()
    .join(
        ref_country,
        on="iso3",
        how="left_anti"
    )
)


print(
    f"UNHCR ISO3 not in ref_country: "
    f"{unmapped.count():,}"
)


display(
    unmapped.orderBy("iso3")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK SPECIAL UNHCR GEOGRAPHIES
# ------------------------------------------------------------

special_codes = [
    "TIB",
    "UNK",
    "XXA"
]


display(
    silver_df
    .filter(
        F.col("origin_iso3").isin(special_codes)
        |
        F.col("asylum_iso3").isin(special_codes)
    )
    .select(
        "origin_iso3",
        "origin_name",
        "asylum_iso3",
        "asylum_name"
    )
    .distinct()
    .orderBy(
        "origin_iso3",
        "asylum_iso3"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLASSIFY GEOGRAPHIES
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "origin_geo_type",
        F.when(
            F.col("origin_iso3") == "UNK",
            "Unknown"
        )
        .when(
            F.col("origin_iso3") == "XXA",
            "Stateless"
        )
        .when(
            F.col("origin_iso3") == "TIB",
            "Special population"
        )
        .otherwise(
            "Country"
        )
    )

    .withColumn(
        "asylum_geo_type",
        F.when(
            F.col("asylum_iso3") == "UNK",
            "Unknown"
        )
        .when(
            F.col("asylum_iso3") == "XXA",
            "Stateless"
        )
        .when(
            F.col("asylum_iso3") == "TIB",
            "Special population"
        )
        .otherwise(
            "Country"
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
# SAVE SILVER POPULATION
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_unhcr_forced_displacement"
    )
)


saved_rows = (
    spark.table(
        "silver_unhcr_forced_displacement"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_unhcr_forced_displacement "
        "row mismatch"
    )


print(
    "silver_unhcr_forced_displacement "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
