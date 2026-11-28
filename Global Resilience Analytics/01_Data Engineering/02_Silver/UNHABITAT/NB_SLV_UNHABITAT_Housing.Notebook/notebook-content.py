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
    "LH_Bronze.dbo.bronze_unhabitat_housing"
)


print(
    f"Bronze rows: "
    f"{bronze_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE LONG FORMAT
# ------------------------------------------------------------

slum_df = (
    bronze_df

    .filter(
        F.col("slum_informal_pct")
        .isNotNull()
    )

    .select(
        "country_code",
        "country_name",
        "sdg_region",
        "sdg_subregion",
        "year",

        F.lit(
            "SLUM_INFORMAL"
        ).alias(
            "indicator_code"
        ),

        F.lit(
            "Urban population living "
            "in slums or informal settlements"
        ).alias(
            "indicator_name"
        ),

        F.col(
            "slum_informal_pct"
        ).alias(
            "value_pct"
        ),

        F.lit(None)
        .cast("double")
        .alias(
            "affordability_threshold_pct"
        ),

        "unit",
        "data_source",
        "footnote",
        "source",
        "dataset",
        "run_id"
    )
)


housing_df = (
    bronze_df

    .filter(
        F.col("inadequate_housing_pct")
        .isNotNull()
    )

    .select(
        "country_code",
        "country_name",
        "sdg_region",
        "sdg_subregion",
        "year",

        F.lit(
            "HOUSING_COST_OVERBURDEN"
        ).alias(
            "indicator_code"
        ),

        F.lit(
            "Urban population living "
            "in inadequate housing"
        ).alias(
            "indicator_name"
        ),

        F.col(
            "inadequate_housing_pct"
        ).alias(
            "value_pct"
        ),

        F.lit(None)
        .cast("double")
        .alias(
            "affordability_threshold_pct"
        ),

        "unit",
        "data_source",
        "footnote",
        "source",
        "dataset",
        "run_id"
    )
)


silver_df = (
    slum_df
    .unionByName(
        housing_df
    )
)


print(
    f"Long-format rows: "
    f"{silver_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# STANDARDIZE M49 CODE
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "m49_code",

        F.lpad(
            F.regexp_replace(
                F.trim(
                    F.col("country_code")
                ),
                r"[^0-9]",
                ""
            ),
            3,
            "0"
        )
    )

    .drop(
        "country_code"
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
        F.lpad(
            F.regexp_replace(
                F.trim(
                    F.col("m49_code")
                ),
                r"[^0-9]",
                ""
            ),
            3,
            "0"
        ).alias(
            "ref_m49"
        ),

        F.upper(
            F.trim(
                F.col("iso3")
            )
        ).alias(
            "iso3"
        )
    )

    .filter(
        F.col("iso3").isNotNull()
    )

    .dropDuplicates([
        "ref_m49"
    ])
)


silver_df = (
    silver_df

    .join(
        F.broadcast(
            country_ref
        ),
        silver_df.m49_code
        ==
        country_ref.ref_m49,
        "left"
    )

    .drop(
        "ref_m49"
    )

    .withColumn(
        "is_standard_country",

        F.col("iso3")
        .isNotNull()
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD GEOGRAPHY KEY
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "geo_key",

        F.when(
            F.col("iso3")
            .isNotNull(),

            F.col("iso3")
        )

        .otherwise(
            F.concat(
                F.lit("M49_"),
                F.col("m49_code")
            )
        )
    )

    .withColumn(
        "geography_type",

        F.when(
            F.col("is_standard_country"),
            F.lit("Country or territory")
        )

        .otherwise(
            F.lit("Regional aggregate")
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
# EXTRACT AFFORDABILITY THRESHOLD
# ------------------------------------------------------------

metadata_text = F.concat_ws(
    " ",
    F.coalesce(
        F.col("data_source"),
        F.lit("")
    ),
    F.coalesce(
        F.col("footnote"),
        F.lit("")
    )
)


silver_df = (
    silver_df

    .withColumn(
        "affordability_threshold_pct",

        F.when(
            F.col("indicator_code")
            != "HOUSING_COST_OVERBURDEN",

            F.lit(None)
            .cast("double")
        )

        .when(
            metadata_text.rlike(
                r"(?i)\b40\s*%"
            ),

            F.lit(40.0)
        )

        .when(
            metadata_text.rlike(
                r"(?i)\b30\s*%"
            ),

            F.lit(30.0)
        )

        .otherwise(
            F.lit(None)
            .cast("double")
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
# CLASSIFY SOURCE STATUS
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "observation_status",

        F.when(
            metadata_text.rlike(
                r"(?i)interpolat"
            ),
            F.lit("Interpolated")
        )

        .when(
            metadata_text.rlike(
                r"(?i)estimat"
            ),
            F.lit("Estimated")
        )

        .otherwise(
            F.lit("Reported or unspecified")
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
# PROFILE SILVER COVERAGE
# ------------------------------------------------------------

display(
    silver_df

    .groupBy(
        "indicator_code"
    )

    .agg(
        F.count("*")
        .alias("observations"),

        F.countDistinct(
            F.when(
                F.col("is_standard_country"),
                F.col("iso3")
            )
        ).alias(
            "standard_countries"
        ),

        F.countDistinct(
            "geo_key"
        ).alias(
            "all_geographies"
        ),

        F.min("year")
        .alias("min_year"),

        F.max("year")
        .alias("max_year")
    )

    .orderBy(
        "indicator_code"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK AFFORDABILITY THRESHOLDS
# ------------------------------------------------------------

display(
    silver_df

    .filter(
        F.col("indicator_code")
        ==
        "HOUSING_COST_OVERBURDEN"
    )

    .groupBy(
        "affordability_threshold_pct"
    )

    .agg(
        F.count("*")
        .alias("observations"),

        F.countDistinct(
            "geo_key"
        ).alias("geographies")
    )

    .orderBy(
        "affordability_threshold_pct"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE VALUES
# ------------------------------------------------------------

rows = silver_df.count()


invalid_values = (
    silver_df

    .filter(
        (F.col("value_pct") < 0)
        |
        (F.col("value_pct") > 100)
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


null_geographies = (
    silver_df

    .filter(
        F.col("geo_key").isNull()
    )

    .count()
)


null_indicators = (
    silver_df

    .filter(
        F.col("indicator_code")
        .isNull()
    )

    .count()
)


print(f"Rows             : {rows:,}")
print(f"Invalid values   : {invalid_values:,}")
print(f"NULL years       : {null_years:,}")
print(f"NULL geographies : {null_geographies:,}")
print(f"NULL indicators  : {null_indicators:,}")


if rows == 0:
    raise ValueError(
        "UN-Habitat Silver dataset is empty"
    )

if invalid_values:
    raise ValueError(
        "UN-Habitat percentage outside 0-100"
    )

if null_years:
    raise ValueError(
        "NULL UN-Habitat years found"
    )

if null_geographies:
    raise ValueError(
        "NULL UN-Habitat geography keys found"
    )

if null_indicators:
    raise ValueError(
        "NULL UN-Habitat indicators found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK BUSINESS GRAIN
# ------------------------------------------------------------

grain_columns = [
    "geo_key",
    "year",
    "indicator_code",
    "affordability_threshold_pct",
    "data_source",
    "footnote"
]


duplicates_df = (
    silver_df

    .groupBy(
        *grain_columns
    )

    .count()

    .filter(
        F.col("count") > 1
    )
)


duplicate_keys = (
    duplicates_df.count()
)


print(
    f"Duplicate Silver keys: "
    f"{duplicate_keys:,}"
)


display(
    duplicates_df
    .orderBy(
        F.desc("count")
    )
    .limit(30)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER
# ------------------------------------------------------------

if duplicate_keys:
    raise ValueError(
        "Resolve duplicate UN-Habitat "
        "Silver keys before saving"
    )


(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(
        "silver_unhabitat_housing"
    )
)


saved_rows = (
    spark.table(
        "silver_unhabitat_housing"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_unhabitat_housing "
        "row mismatch"
    )


print(
    "silver_unhabitat_housing "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
