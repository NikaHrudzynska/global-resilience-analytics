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
# LOAD BRONZE DATA
# ------------------------------------------------------------

bronze_df = spark.table("LH_Bronze.dbo.bronze_worldbank")

entity_bronze_df = spark.table("LH_Bronze.dbo.bronze_worldbank_entities")

print(f"Indicators rows: {bronze_df.count():,}")
print(f"Entities rows: {entity_bronze_df.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN INDICATOR SCHEMA
# ------------------------------------------------------------

from pyspark.sql import functions as F


silver_df = (
    bronze_df
    .select(
        F.col("countryiso3code").alias("iso3"),
        F.col("country.value").alias("country_name"),
        F.col("date").cast("int").alias("year"),
        F.col("indicator_code"),
        F.col("indicator_name"),
        F.col("value"),
        F.col("unit"),
        F.col("source"),
        F.col("dataset"),
        F.col("run_id")
    )
)

WORLD_BANK_UNITS = {
    "SP.DYN.TFRT.IN": "births per woman",
    "FP.CPI.TOTL.ZG": "annual %",
    "MS.MIL.XPND.CD": "current US$",
    "NY.GDP.PCAP.CD": "current US$",
    "SH.XPD.CHEX.GD.ZS": "% of GDP",
    "SL.UEM.TOTL.ZS": "% of total labor force",
    "SP.POP.TOTL": "persons",
    "SP.URB.TOTL.IN.ZS": "% of total population"
}

unit_map = F.create_map(
    [
        x
        for code, unit in WORLD_BANK_UNITS.items()
        for x in (F.lit(code), F.lit(unit))
    ]
)

silver_df = silver_df.withColumn(
    "unit",
    F.coalesce(
        F.when(
            F.trim(F.col("unit")) != "",
            F.trim(F.col("unit"))
        ),
        unit_map[F.col("indicator_code")]
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN ENTITY REFERENCE
# ------------------------------------------------------------

entity_ref = (
    entity_bronze_df
    .select(
        F.col("id").alias("iso3"),
        F.col("iso2Code").alias("iso2"),
        F.col("name").alias("entity_name"),

        F.col("region.id").alias("region_code"),
        F.col("region.value").alias("region"),

        F.col("incomeLevel.id").alias("income_level_code"),
        F.col("incomeLevel.value").alias("income_level"),

        F.col("lendingType.id").alias("lending_type_code"),
        F.col("lendingType.value").alias("lending_type"),

        F.col("capitalCity").alias("capital_city"),

        F.col("longitude")
            .cast("double")
            .alias("longitude"),

        F.col("latitude")
            .cast("double")
            .alias("latitude")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLASSIFY ENTITY TYPE
# ------------------------------------------------------------

entity_ref = (
    entity_ref
    .withColumn(
        "entity_type",
        F.when(
            F.col("region") == "Aggregates",
            F.lit("Aggregate")
        )
        .otherwise(
            F.lit("Country")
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
# CHECK ENTITY TYPES
# ------------------------------------------------------------

display(
    entity_ref
    .groupBy("entity_type")
    .count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    entity_ref
    .select(
        "iso3",
        "entity_name",
        "region",
        "income_level",
        "entity_type"
    )
    .orderBy(
        "entity_type",
        "entity_name"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# JOIN INDICATORS WITH ENTITY REFERENCE
# ------------------------------------------------------------

silver_joined_df = (
    silver_df
    .join(
        entity_ref,
        on="iso3",
        how="left"
    )
)

print(
    f"Rows after join: "
    f"{silver_joined_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK UNMATCHED ENTITIES
# ------------------------------------------------------------

unmatched_df = (
    silver_joined_df
    .filter(F.col("entity_type").isNull())
)

unmatched_count = unmatched_df.count()

print(f"Unmatched rows: {unmatched_count:,}")

display(
    unmatched_df
    .select(
        "iso3",
        "country_name"
    )
    .distinct()
    .orderBy("iso3")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RECOVER MISSING ENTITY CODES
# ------------------------------------------------------------

name_ref = (
    entity_ref
    .select(
        F.col("iso3").alias("ref_iso3"),
        F.col("entity_name")
    )
    .dropDuplicates(["entity_name"])
)

silver_fixed_df = (
    silver_df
    .join(
        name_ref,
        silver_df["country_name"] == name_ref["entity_name"],
        "left"
    )
    .withColumn(
        "iso3",
        F.when(
            F.col("iso3").isNull() |
            (F.trim(F.col("iso3")) == ""),
            F.col("ref_iso3")
        )
        .otherwise(F.col("iso3"))
    )
    .drop(
        "ref_iso3",
        "entity_name"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK RECOVERED ENTITY CODES
# ------------------------------------------------------------

display(
    silver_fixed_df
    .filter(
        F.col("country_name").isin(
            "Not classified",
            "Low income",
            "Lower middle income",
            "High income",
            "Upper middle income"
        )
    )
    .select(
        "iso3",
        "country_name"
    )
    .distinct()
    .orderBy("country_name")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# JOIN WITH ENTITY REFERENCE
# ------------------------------------------------------------

silver_joined_df = (
    silver_fixed_df
    .join(
        entity_ref,
        on="iso3",
        how="left"
    )
)

print(
    f"Rows after join: "
    f"{silver_joined_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK UNMATCHED ENTITIES
# ------------------------------------------------------------

unmatched_df = (
    silver_joined_df
    .filter(
        F.col("entity_type").isNull()
    )
)

unmatched_count = unmatched_df.count()

print(
    f"Unmatched rows: "
    f"{unmatched_count:,}"
)

display(
    unmatched_df
    .select(
        "iso3",
        "country_name"
    )
    .distinct()
    .orderBy("iso3")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK ENTITY DISTRIBUTION
# ------------------------------------------------------------

display(
    silver_joined_df
    .groupBy("entity_type")
    .count()
    .orderBy("entity_type")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK DUPLICATE BUSINESS KEYS
# ------------------------------------------------------------

duplicates_df = (
    silver_joined_df
    .groupBy(
        "iso3",
        "year",
        "indicator_code"
    )
    .count()
    .filter(
        F.col("count") > 1
    )
)

duplicate_count = duplicates_df.count()

print(
    f"Duplicate business keys: "
    f"{duplicate_count:,}"
)

display(duplicates_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK NULL VALUES
# ------------------------------------------------------------

null_profile = (
    silver_joined_df
    .groupBy(
        "indicator_code",
        "indicator_name"
    )
    .agg(
        F.count("*").alias("total_rows"),
        F.count("value").alias("observations")
    )
    .withColumn(
        "null_values",
        F.col("total_rows")
        - F.col("observations")
    )
    .withColumn(
        "null_pct",
        F.round(
            F.col("null_values")
            / F.col("total_rows")
            * 100,
            2
        )
    )
    .orderBy(
        F.desc("null_pct")
    )
)

display(null_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FINAL SILVER SCHEMA
# ------------------------------------------------------------

silver_final_df = (
    silver_joined_df
    .select(
        "iso3",
        "iso2",
        "country_name",
        "entity_type",

        "region_code",
        "region",
        "income_level_code",
        "income_level",
        "lending_type_code",
        "lending_type",

        "year",

        "indicator_code",
        "indicator_name",
        "value",
        "unit",

        "capital_city",
        "longitude",
        "latitude",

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
# FINAL SILVER VALIDATION
# ------------------------------------------------------------

silver_rows = silver_final_df.count()

print(f"Silver rows: {silver_rows:,}")
print(
    f"Countries/Aggregates: "
    f"{silver_final_df.select('iso3').distinct().count():,}"
)
print(
    f"Indicators: "
    f"{silver_final_df.select('indicator_code').distinct().count():,}"
)

silver_final_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER DELTA TABLE
# ------------------------------------------------------------

silver_final_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_worldbank")

print("Delta table created: silver_worldbank")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SILVER TABLE RECONCILIATION
# ------------------------------------------------------------

saved_silver_df = spark.table("silver_worldbank")

expected_rows = silver_final_df.count()
saved_rows = saved_silver_df.count()

print(f"Expected rows : {expected_rows:,}")
print(f"Saved rows    : {saved_rows:,}")

if expected_rows != saved_rows:
    raise ValueError(
        f"Silver row count mismatch: "
        f"{expected_rows:,} != {saved_rows:,}"
    )

print("Silver table reconciliation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
