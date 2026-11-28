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
# LOAD BRONZE COUNTRY-YEAR
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_country_year"
)

country_ref = spark.table(
    "ref_ucdp_country"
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
# CLEAN COUNTRY-YEAR SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("country"),
        F.col("country_id")
            .cast("int")
            .alias("gwno"),

        F.col("year")
            .cast("int")
            .alias("year"),

        F.col("region"),

        # State-based
        F.col("sb_exist")
            .cast("int")
            .alias("state_based_flag"),

        F.col("sb_dyad_count")
            .cast("int")
            .alias("state_based_dyads"),

        F.col("sb_total_deaths_best")
            .cast("int")
            .alias("state_based_deaths_best"),

        F.col("sb_total_deaths_low")
            .cast("int")
            .alias("state_based_deaths_low"),

        F.col("sb_total_deaths_high")
            .cast("int")
            .alias("state_based_deaths_high"),

        # Non-state
        F.col("ns_exist")
            .cast("int")
            .alias("non_state_flag"),

        F.col("ns_dyad_count")
            .cast("int")
            .alias("non_state_dyads"),

        F.col("ns_total_deaths_best")
            .cast("int")
            .alias("non_state_deaths_best"),

        F.col("ns_total_deaths_low")
            .cast("int")
            .alias("non_state_deaths_low"),

        F.col("ns_total_deaths_high")
            .cast("int")
            .alias("non_state_deaths_high"),

        # One-sided
        F.col("os_exist")
            .cast("int")
            .alias("one_sided_flag"),

        F.col("os_dyad_count")
            .cast("int")
            .alias("one_sided_actors"),

        F.col("os_total_deaths_best")
            .cast("int")
            .alias("one_sided_deaths_best"),

        F.col("os_total_deaths_low")
            .cast("int")
            .alias("one_sided_deaths_low"),

        F.col("os_total_deaths_high")
            .cast("int")
            .alias("one_sided_deaths_high"),

        # Civilian deaths
        F.col("sb_deaths_civilians")
            .cast("int")
            .alias("state_based_civilian_deaths"),

        F.col("ns_deaths_civilians")
            .cast("int")
            .alias("non_state_civilian_deaths"),

        F.col("version")
            .cast("double")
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
# ADD CANONICAL ENTITY
# ------------------------------------------------------------

silver_df = (
    silver_df
    .join(
        F.broadcast(
            country_ref.select(
                "gwno",
                F.col("gw_code").alias("ucdp_country_code"),
                F.col("canonical_entity_code").alias("entity_code")
            )
        ),
        "gwno",
        "left"
    )
    .withColumn("iso3", F.col("entity_code"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD TOTAL ORGANIZED VIOLENCE
# ------------------------------------------------------------

totals_df = (
    bronze_df
    .select(
        F.col("country_id")
            .cast("int")
            .alias("gwno"),

        F.col("year")
            .cast("int")
            .alias("year"),

        F.col(
            "cumulative_total_deaths_in_orgvio_best"
        )
        .cast("int")
        .alias("organized_violence_deaths_best"),

        F.col(
            "cumulative_total_deaths_in_orgvio_low"
        )
        .cast("int")
        .alias("organized_violence_deaths_low"),

        F.col(
            "cumulative_total_deaths_in_orgvio_high"
        )
        .cast("int")
        .alias("organized_violence_deaths_high"),

        F.col(
            "cumulative_total_deaths_civilians_in_orgvio"
        )
        .cast("int")
        .alias("organized_violence_civilian_deaths")
    )
)


silver_df = silver_df.join(
    totals_df,
    on=["gwno", "year"],
    how="left"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD SUMMARY FLAGS
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "organized_violence_flag",
        F.when(
            (F.col("state_based_flag") == 1)
            | (F.col("non_state_flag") == 1)
            | (F.col("one_sided_flag") == 1),
            1
        ).otherwise(0)
    )

    .withColumn(
        "violence_type_count",

        F.coalesce(
            F.col("state_based_flag"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("non_state_flag"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("one_sided_flag"),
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

business_keys = (
    silver_df
    .select(
        "iso3",
        "year"
    )
    .distinct()
    .count()
)

unmapped = (
    silver_df
    .filter(
        F.col("iso3").isNull()
    )
    .count()
)

negative_deaths = (
    silver_df
    .filter(
        (F.col("organized_violence_deaths_best") < 0)
        | (F.col("state_based_deaths_best") < 0)
        | (F.col("non_state_deaths_best") < 0)
        | (F.col("one_sided_deaths_best") < 0)
    )
    .count()
)


print(f"Rows              : {rows:,}")
print(f"Country-year keys : {business_keys:,}")
print(f"Unmapped countries: {unmapped:,}")
print(f"Negative deaths   : {negative_deaths:,}")


if rows != business_keys:
    raise ValueError(
        "Duplicate ISO3 + year keys found"
    )

if unmapped:
    raise ValueError(
        "Unmapped UCDP countries found"
    )

if negative_deaths:
    raise ValueError(
        "Negative fatality values found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER COUNTRY-YEAR
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_country_year"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_country_year"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_country_year row mismatch"
    )


print(
    "silver_ucdp_country_year "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
