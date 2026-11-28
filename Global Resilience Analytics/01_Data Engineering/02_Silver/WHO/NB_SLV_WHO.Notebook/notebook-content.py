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
# LOAD BRONZE WHO
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_who_df = spark.table("LH_Bronze.dbo.bronze_who")

print(f"Bronze WHO rows: {bronze_who_df.count():,}")

print(
    "Indicators: "
    f"{bronze_who_df.select('selected_indicator_code').distinct().count()}"
)

bronze_who_df.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# INSPECT WHO COLUMNS
# ------------------------------------------------------------

print(f"Total columns: {len(bronze_who_df.columns)}")

for column in bronze_who_df.columns:
    print(column)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE WHO VALUE COLUMNS
# ------------------------------------------------------------

value_columns = [
    "AMOUNT_N",
    "RATE_PER_100000_N",
    "RATE_PER_1000_N",
    "RATE_PER_10000_N",
    "RATE_PER_100_N",
    "RATE_PER_CAPITA_N",
    "INDEX_N"
]

profile_expr = [
    F.count(
        F.when(
            F.col(column).isNotNull(),
            column
        )
    ).alias(column)
    for column in value_columns
]

value_profile = (
    bronze_who_df
    .groupBy(
        "selected_indicator_code",
        "selected_indicator_name"
    )
    .agg(*profile_expr)
    .orderBy("selected_indicator_code")
)

display(value_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# WHO MEASUREMENT CONFIGURATION
# ------------------------------------------------------------

VALUE_CONFIG = {
    "ALCOHOL_CONSUMPTION":
        ("RATE_PER_CAPITA", "litres per capita"),

    "FAMILY_PLANNING_MODERN":
        ("RATE_PER_100", "%"),

    "HOMICIDE_MORTALITY":
        ("RATE_PER_100000", "per 100,000 population"),

    "HWF_0001":
        ("RATE_PER_10000", "per 10,000 population"),

    "HWF_0006":
        ("RATE_PER_10000", "per 10,000 population"),

    "MDG_0000000025":
        ("RATE_PER_100", "%"),

    "MDG_0000000026":
        ("RATE_PER_100000", "per 100,000 live births"),

    "NEONATAL_MORTALITY":
        ("RATE_PER_1000", "per 1,000 live births"),

    "SDGIPV12M":
        ("RATE_PER_100", "%"),

    "SDGSUICIDE":
        ("RATE_PER_100000", "per 100,000 population"),

    "UHC_INDEX_REPORTED":
        ("INDEX", "index"),

    "UNDER_FIVE_MORTALITY":
        ("RATE_PER_1000", "per 1,000 live births"),

    "WHOSIS_000001":
        ("AMOUNT", "years"),

    "WHOSIS_000002":
        ("AMOUNT", "years")
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# NORMALIZE WHO VALUES
# ------------------------------------------------------------

silver_who_df = (
    bronze_who_df

    .withColumn(
        "value",
        F.coalesce(
            F.col("AMOUNT_N"),
            F.col("RATE_PER_100000_N"),
            F.col("RATE_PER_1000_N"),
            F.col("RATE_PER_10000_N"),
            F.col("RATE_PER_100_N"),
            F.col("RATE_PER_CAPITA_N"),
            F.col("INDEX_N")
        ).cast("double")
    )

    .withColumn(
        "lower_bound",
        F.coalesce(
            F.col("AMOUNT_NL"),
            F.col("RATE_PER_100000_NL"),
            F.col("RATE_PER_1000_NL"),
            F.col("RATE_PER_100_NL"),
            F.col("RATE_PER_CAPITA_NL")
        ).cast("double")
    )

    .withColumn(
        "upper_bound",
        F.coalesce(
            F.col("AMOUNT_NU"),
            F.col("RATE_PER_100000_NU"),
            F.col("RATE_PER_1000_NU"),
            F.col("RATE_PER_100_NU"),
            F.col("RATE_PER_CAPITA_NU")
        ).cast("double")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE WHO DIMENSIONS
# ------------------------------------------------------------

dimension_profile = (
    bronze_who_df
    .groupBy(
        "selected_indicator_code",
        "selected_indicator_name"
    )
    .agg(
        F.count("*").alias("rows"),

        F.countDistinct("DIM_SEX")
            .alias("sex_values"),

        F.countDistinct("DIM_AGE")
            .alias("age_values"),

        F.countDistinct("DIM_POP_WEALTH_QUINTILE")
            .alias("wealth_values")
    )
    .orderBy("selected_indicator_code")
)

display(dimension_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK WHO DIMENSION VALUES
# ------------------------------------------------------------

dimensions = [
    "DIM_SEX",
    "DIM_AGE",
    "DIM_POP_WEALTH_QUINTILE"
]

for dimension in dimensions:

    print(f"--- {dimension} ---")

    display(
        bronze_who_df
        .filter(F.col(dimension).isNotNull())
        .select(
            "selected_indicator_code",
            dimension
        )
        .distinct()
        .orderBy(
            "selected_indicator_code",
            dimension
        )
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE TIME AND GEOGRAPHY
# ------------------------------------------------------------

time_geo_profile = (
    bronze_who_df
    .groupBy("selected_indicator_code")
    .agg(
        F.min(
            F.col("DIM_TIME").cast("int")
        ).alias("first_year"),

        F.max(
            F.col("DIM_TIME").cast("int")
        ).alias("last_year"),

        F.countDistinct(
            "DIM_GEO_CODE_M49"
        ).alias("geographies"),

        F.collect_set(
            "DIM_TIME_TYPE"
        ).alias("time_types"),

        F.collect_set(
            "DIM_GEO_CODE_TYPE"
        ).alias("geo_types")
    )
    .orderBy("selected_indicator_code")
)

display(time_geo_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK WHO BUSINESS KEY
# ------------------------------------------------------------

key_columns = [
    "selected_indicator_code",
    "DIM_GEO_CODE_M49",
    "DIM_TIME",
    "DIM_SEX",
    "DIM_AGE",
    "DIM_POP_WEALTH_QUINTILE"
]

duplicates_df = (
    bronze_who_df
    .groupBy(*key_columns)
    .count()
    .filter(F.col("count") > 1)
)

duplicate_keys = duplicates_df.count()

print(
    f"Duplicate candidate business keys: "
    f"{duplicate_keys:,}"
)

display(
    duplicates_df
    .orderBy(F.desc("count"))
    .limit(50)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK WHO GEOGRAPHY TYPES
# ------------------------------------------------------------

display(
    bronze_who_df
    .select(
        "selected_indicator_code",
        "DIM_GEO_CODE_TYPE"
    )
    .distinct()
    .orderBy(
        "selected_indicator_code",
        "DIM_GEO_CODE_TYPE"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLASSIFY WHO GEOGRAPHY
# ------------------------------------------------------------

who_geo_df = (
    bronze_who_df
    .withColumn(
        "entity_type",
        F.when(
            F.col("DIM_GEO_CODE_TYPE") == "COUNTRY",
            F.lit("Country")
        )
        .when(
            F.col("DIM_GEO_CODE_TYPE") == "OVERSEAS TERRITORY",
            F.lit("Territory")
        )
        .otherwise(
            F.lit("Aggregate")
        )
    )
)

display(
    who_geo_df
    .groupBy(
        "entity_type",
        "DIM_GEO_CODE_TYPE"
    )
    .count()
    .orderBy(
        "entity_type",
        "DIM_GEO_CODE_TYPE"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# WHO MEASUREMENT UNITS
# ------------------------------------------------------------

WHO_UNITS = {
    "ALCOHOL_CONSUMPTION": "litres per capita",
    "FAMILY_PLANNING_MODERN": "%",
    "HOMICIDE_MORTALITY": "per 100,000 population",
    "HWF_0001": "per 10,000 population",
    "HWF_0006": "per 10,000 population",
    "MDG_0000000025": "%",
    "MDG_0000000026": "per 100,000 live births",
    "NEONATAL_MORTALITY": "per 1,000 live births",
    "SDGIPV12M": "%",
    "SDGSUICIDE": "per 100,000 population",
    "UHC_INDEX_REPORTED": "index",
    "UNDER_FIVE_MORTALITY": "per 1,000 live births",
    "WHOSIS_000001": "years",
    "WHOSIS_000002": "years"
}

unit_map = F.create_map(
    *[
        x
        for code, unit in WHO_UNITS.items()
        for x in (F.lit(code), F.lit(unit))
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# NORMALIZE WHO VALUES
# ------------------------------------------------------------

who_normalized_df = (
    who_geo_df

    .withColumn(
        "value",
        F.coalesce(
            "AMOUNT_N",
            "RATE_PER_100000_N",
            "RATE_PER_1000_N",
            "RATE_PER_10000_N",
            "RATE_PER_100_N",
            "RATE_PER_CAPITA_N",
            "INDEX_N"
        ).cast("double")
    )

    .withColumn(
        "lower_bound",
        F.coalesce(
            "AMOUNT_NL",
            "RATE_PER_100000_NL",
            "RATE_PER_1000_NL",
            "RATE_PER_100_NL",
            "RATE_PER_CAPITA_NL"
        ).cast("double")
    )

    .withColumn(
        "upper_bound",
        F.coalesce(
            "AMOUNT_NU",
            "RATE_PER_100000_NU",
            "RATE_PER_1000_NU",
            "RATE_PER_100_NU",
            "RATE_PER_CAPITA_NU"
        ).cast("double")
    )

    .withColumn(
        "unit",
        unit_map[F.col("selected_indicator_code")]
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE NORMALIZED VALUES
# ------------------------------------------------------------

value_check = (
    who_normalized_df
    .groupBy(
        "selected_indicator_code",
        "selected_indicator_name",
        "unit"
    )
    .agg(
        F.count("*").alias("rows"),
        F.count("value").alias("values")
    )
    .withColumn(
        "null_values",
        F.col("rows") - F.col("values")
    )
    .withColumn(
        "null_pct",
        F.round(
            F.col("null_values")
            / F.col("rows")
            * 100,
            2
        )
    )
    .orderBy("selected_indicator_code")
)

display(value_check)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# INSPECT WHO COUNTRY GEOGRAPHY
# ------------------------------------------------------------

who_countries = (
    who_normalized_df
    .filter(
        F.col("entity_type") == "Country"
    )
    .select(
        "DIM_GEO_CODE_M49",
        "GEO_NAME_SHORT"
    )
    .distinct()
    .orderBy("GEO_NAME_SHORT")
)

print(
    "WHO countries: "
    f"{who_countries.count():,}"
)

display(who_countries)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# MAP WHO M49 TO ISO3
# ------------------------------------------------------------

country_ref_df = (
    spark.table("ref_country")
    .select(
        "m49_code",
        "iso2",
        "iso3",
        "country_name_un"
    )
)

who_mapped_df = (
    who_normalized_df

    .withColumn(
        "m49_code",
        F.lpad(
            F.col("DIM_GEO_CODE_M49")
            .cast("string"),
            3,
            "0"
        )
    )

    .join(
        F.broadcast(country_ref_df),
        on="m49_code",
        how="left"
    )
)

print(
    f"WHO rows after mapping: "
    f"{who_mapped_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE WHO COUNTRY MAPPING
# ------------------------------------------------------------

unmatched_countries = (
    who_mapped_df
    .filter(
        (F.col("entity_type") == "Country")
        &
        F.col("iso3").isNull()
    )
)

unmatched_count = unmatched_countries.count()

print(
    f"Unmatched WHO countries: "
    f"{unmatched_count:,}"
)

display(
    unmatched_countries
    .select(
        "m49_code",
        "GEO_NAME_SHORT"
    )
    .distinct()
    .orderBy("GEO_NAME_SHORT")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# COUNTRY CODE EXCEPTIONS
# ------------------------------------------------------------

COUNTRY_EXCEPTIONS = {
    "412": "XKX"
}

exception_map = F.create_map(
    *[
        item
        for m49, iso3 in COUNTRY_EXCEPTIONS.items()
        for item in (
            F.lit(m49),
            F.lit(iso3)
        )
    ]
)


who_mapped_df = (
    who_mapped_df
    .withColumn(
        "iso3",
        F.coalesce(
            F.col("iso3"),
            exception_map[F.col("m49_code")]
        )
    )
    .withColumn(
        "iso3_mapping_method",
        F.when(
            exception_map[F.col("m49_code")].isNotNull(),
            F.lit("Manual exception")
        )
        .when(
            F.col("iso3").isNotNull(),
            F.lit("UN M49")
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
# RECHECK WHO COUNTRY MAPPING
# ------------------------------------------------------------

unmatched_countries = (
    who_mapped_df
    .filter(
        (F.col("entity_type") == "Country")
        &
        F.col("iso3").isNull()
    )
)

unmatched_count = unmatched_countries.count()

print(
    f"Unmatched WHO countries: "
    f"{unmatched_count:,}"
)

display(
    unmatched_countries
    .select(
        "m49_code",
        "GEO_NAME_SHORT"
    )
    .distinct()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK KOSOVO MAPPING
# ------------------------------------------------------------

display(
    who_mapped_df
    .filter(
        F.col("m49_code") == "412"
    )
    .select(
        "m49_code",
        "iso3",
        "GEO_NAME_SHORT",
        "iso3_mapping_method"
    )
    .distinct()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FINAL SILVER WHO SCHEMA
# ------------------------------------------------------------

silver_who_final_df = (
    who_mapped_df
    .select(
        "iso3",
        "iso2",
        "m49_code",

        F.col("GEO_NAME_SHORT")
            .alias("country_name"),

        F.col("DIM_GEO_CODE_TYPE")
            .alias("geo_type"),

        "entity_type",
        "iso3_mapping_method",

        F.col("DIM_TIME")
            .cast("int")
            .alias("year"),

        F.col("selected_indicator_code")
            .alias("indicator_code"),

        F.col("selected_indicator_name")
            .alias("indicator_name"),

        F.col("DIM_SEX")
            .alias("sex"),

        F.col("DIM_AGE")
            .alias("age_group"),

        F.col("DIM_POP_WEALTH_QUINTILE")
            .alias("wealth_quintile"),

        "value",
        "lower_bound",
        "upper_bound",
        "unit",

        F.col("DIM_PUBLISH_STATE_CODE")
            .alias("publish_state"),

        F.col("IND_UUID")
            .alias("who_unique_id"),

        "source",
        "dataset",

        F.col("source_run_id")
            .alias("run_id"),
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

silver_rows = silver_who_final_df.count()

silver_indicators = (
    silver_who_final_df
    .select("indicator_code")
    .distinct()
    .count()
)

unmatched_countries = (
    silver_who_final_df
    .filter(
        (F.col("entity_type") == "Country")
        &
        F.col("iso3").isNull()
    )
    .count()
)

null_values = (
    silver_who_final_df
    .filter(F.col("value").isNull())
    .count()
)


print(f"Silver rows        : {silver_rows:,}")
print(f"Indicators         : {silver_indicators}")
print(f"Unmatched countries: {unmatched_countries:,}")
print(f"NULL values        : {null_values:,}")


if silver_rows != 158_282:
    raise ValueError(
        f"Expected 158,282 rows, "
        f"found {silver_rows:,}"
    )

if silver_indicators != 14:
    raise ValueError(
        f"Expected 14 indicators, "
        f"found {silver_indicators}"
    )

if unmatched_countries != 0:
    raise ValueError(
        "Unmatched WHO countries remain."
    )

if null_values != 0:
    raise ValueError(
        "Normalized WHO values contain NULLs."
    )


print("WHO Silver validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK FINAL ENTITY DISTRIBUTION
# ------------------------------------------------------------

display(
    silver_who_final_df
    .groupBy(
        "entity_type",
        "geo_type"
    )
    .count()
    .orderBy(
        "entity_type",
        "geo_type"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER WHO
# ------------------------------------------------------------

(
    silver_who_final_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_who")
)

print("Delta table created: silver_who")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SILVER TABLE RECONCILIATION
# ------------------------------------------------------------

saved_who_df = spark.table("silver_who")

saved_rows = saved_who_df.count()

saved_indicators = (
    saved_who_df
    .select("indicator_code")
    .distinct()
    .count()
)

print(
    f"Expected rows      : {silver_rows:,}"
)

print(
    f"Saved rows         : {saved_rows:,}"
)

print(
    f"Expected indicators: {silver_indicators}"
)

print(
    f"Saved indicators   : {saved_indicators}"
)


if (
    saved_rows != silver_rows
    or saved_indicators != silver_indicators
):
    raise ValueError(
        "WHO Silver table reconciliation failed."
    )


print(
    "WHO Silver table reconciliation successful"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
