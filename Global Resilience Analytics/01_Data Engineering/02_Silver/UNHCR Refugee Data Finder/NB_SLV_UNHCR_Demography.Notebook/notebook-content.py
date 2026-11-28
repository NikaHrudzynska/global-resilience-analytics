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
    "LH_Bronze.dbo.bronze_unhcr_demography"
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
# PROFILE POPULATION TYPES
# ------------------------------------------------------------

display(
    bronze_df
    .groupBy("pop_type")
    .count()
    .orderBy("pop_type")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FILTER CROSS-BORDER POPULATIONS
# ------------------------------------------------------------

silver_source_df = (
    bronze_df
    .filter(
        ~F.upper(
            F.coalesce(
                F.col("pop_type"),
                F.lit("")
            )
        ).isin(
            "IDP",
            "IDP_RET",
            "RETURNED_IDPS"
        )
    )
)


print(
    f"Cross-border rows: "
    f"{silver_source_df.count():,}"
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
    silver_source_df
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

        F.upper("pop_type")
            .alias("population_type"),

        F.col("f_0_4")
            .cast("long")
            .alias("female_0_4"),

        F.col("f_5_11")
            .cast("long")
            .alias("female_5_11"),

        F.col("f_12_17")
            .cast("long")
            .alias("female_12_17"),

        F.col("f_18_59")
            .cast("long")
            .alias("female_18_59"),

        F.col("f_60")
            .cast("long")
            .alias("female_60_plus"),

        F.col("f_other")
            .cast("long")
            .alias("female_other"),

        F.col("f_total")
            .cast("long")
            .alias("female_total"),

        F.col("m_0_4")
            .cast("long")
            .alias("male_0_4"),

        F.col("m_5_11")
            .cast("long")
            .alias("male_5_11"),

        F.col("m_12_17")
            .cast("long")
            .alias("male_12_17"),

        F.col("m_18_59")
            .cast("long")
            .alias("male_18_59"),

        F.col("m_60")
            .cast("long")
            .alias("male_60_plus"),

        F.col("m_other")
            .cast("long")
            .alias("male_other"),

        F.col("m_total")
            .cast("long")
            .alias("male_total"),

        F.col("total")
            .cast("long")
            .alias("population_total"),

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
# ADD DEMOGRAPHIC MEASURES
# ------------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "children_0_17",
        F.coalesce(
            F.col("female_0_4"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("female_5_11"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("female_12_17"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("male_0_4"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("male_5_11"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("male_12_17"),
            F.lit(0)
        )
    )

    .withColumn(
        "working_age_18_59",
        F.coalesce(
            F.col("female_18_59"),
            F.lit(0)
        )
        +
        F.coalesce(
            F.col("male_18_59"),
            F.lit(0)
        )
    )

    .withColumn(
        "children_share",
        F.when(
            F.col("population_total") > 0,
            F.col("children_0_17")
            / F.col("population_total")
        )
    )

    .withColumn(
        "female_share",
        F.when(
            F.col("population_total") > 0,
            F.col("female_total")
            / F.col("population_total")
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
        .otherwise("Country")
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
        .otherwise("Country")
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
        "year",
        "population_type"
    )
    .distinct()
    .count()
)

negative_values = (
    silver_df
    .filter(
        (F.col("female_total") < 0)
        | (F.col("male_total") < 0)
        | (F.col("population_total") < 0)
        | (F.col("children_0_17") < 0)
    )
    .count()
)

invalid_shares = (
    silver_df
    .filter(
        (F.col("children_share") < 0)
        | (F.col("children_share") > 1)
        | (F.col("female_share") < 0)
        | (F.col("female_share") > 1)
    )
    .count()
)


print(f"Rows           : {rows:,}")
print(f"Unique keys    : {keys:,}")
print(f"Negative values: {negative_values:,}")
print(f"Invalid shares : {invalid_shares:,}")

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
        "year",
        "population_type"
    )
    .count()
    .filter(
        F.col("count") > 1
    )
)


duplicate_keys = duplicates_df.count()


print(
    f"Duplicate demographic keys: "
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
# SAVE SILVER DEMOGRAPHY
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_unhcr_refugee_demography"
    )
)


saved_rows = (
    spark.table(
        "silver_unhcr_refugee_demography"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_unhcr_refugee_demography "
        "row mismatch"
    )


print(
    "silver_unhcr_refugee_demography "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
