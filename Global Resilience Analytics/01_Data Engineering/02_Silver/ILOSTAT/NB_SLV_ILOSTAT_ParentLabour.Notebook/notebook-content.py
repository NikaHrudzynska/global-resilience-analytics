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
    "LH_Bronze.dbo.bronze_ilostat_parent_labour"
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
# PROFILE CLASSIFICATIONS
# ------------------------------------------------------------

print("CLASSIF 1")

display(
    bronze_df
    .select("classif1_label")
    .distinct()
    .orderBy("classif1_label")
)


print("CLASSIF 2")

display(
    bronze_df
    .select("classif2_label")
    .distinct()
    .orderBy("classif2_label")
)


print("SEX")

display(
    bronze_df
    .select("sex_label")
    .distinct()
    .orderBy("sex_label")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN PARENT LABOUR SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("ref_area_label")
            .alias("country_name"),

        F.col("time")
            .cast("int")
            .alias("year"),

        F.col("sex_label")
            .alias("sex"),

        F.regexp_replace(
            F.col("classif1_label"),
            r"^Household type:\s*",
            ""
        )
        .alias("household_type"),

        F.regexp_replace(
            F.regexp_replace(
                F.col("classif2_label"),
                r"^Number of children under age 6:\s*",
                ""
            ),
            r"^Presence of children under age 6:\s*",
            ""
        )
        .alias("children_under_6"),

        F.col("obs_value")
            .cast("double")
            .alias("labour_force_participation_rate"),

        F.col("obs_status_label")
            .alias("observation_status"),

        F.col("source_label")
            .alias("source_detail"),

        "source",
        "dataset",
        "indicator_code",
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
# FILTER ANALYTICAL POPULATIONS
# ------------------------------------------------------------

silver_df = (
    silver_df
    .filter(
        F.col("sex").isin(
            "Female",
            "Male"
        )
    )
    .filter(
        F.col("household_type") != "Total"
    )
    .filter(
        F.col("children_under_6") != "Total"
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
        F.lower(
            F.trim("country_name_un")
        ).alias("country_key"),

        "iso3"
    )
)


NAME_MAP = {
    "Bolivia, Plurinational State of":
        "Bolivia (Plurinational State of)",

    "Cape Verde":
        "Cabo Verde",

    "Congo, Democratic Republic of the":
        "Democratic Republic of the Congo",

    "Côte d'Ivoire":
        "Côte d’Ivoire",

    "Iran, Islamic Republic of":
        "Iran (Islamic Republic of)",

    "Micronesia, Federated States of":
        "Micronesia (Federated States of)",

    "Netherlands":
        "Netherlands (Kingdom of the)",

    "Tanzania, United Republic of":
        "United Republic of Tanzania",

    "Venezuela, Bolivarian Republic of":
        "Venezuela (Bolivarian Republic of)"
}


mapping_expr = F.create_map(
    *[
        item
        for key, value in NAME_MAP.items()
        for item in (
            F.lit(key),
            F.lit(value)
        )
    ]
)


silver_df = (
    silver_df

    .withColumn(
        "country_name_match",
        F.coalesce(
            mapping_expr[F.col("country_name")],
            F.col("country_name")
        )
    )

    .join(
        F.broadcast(country_ref),
        F.lower(
            F.trim("country_name_match")
        )
        ==
        country_ref.country_key,
        "left"
    )

    .drop(
        "country_key",
        "country_name_match"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK COUNTRY MAPPING
# ------------------------------------------------------------

unmapped = (
    silver_df
    .filter(
        F.col("iso3").isNull()
    )
    .select("country_name")
    .distinct()
)


print(
    f"Unmapped countries: "
    f"{unmapped.count():,}"
)


display(
    unmapped.orderBy("country_name")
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

silver_df = (
    silver_df
    .withColumn(
        "geo_key",
        F.coalesce(
            F.col("iso3"),
            F.concat(
                F.lit("UNMAPPED_"),
                F.upper(
                    F.regexp_replace(
                        F.col("country_name"),
                        r"[^A-Za-z0-9]",
                        "_"
                    )
                )
            )
        )
    )
)


rows = silver_df.count()

keys = (
    silver_df
    .select(
        "geo_key",
        "year",
        "sex",
        "household_type",
        "children_under_6"
    )
    .distinct()
    .count()
)

invalid_rates = (
    silver_df
    .filter(
        (F.col("labour_force_participation_rate") < 0)
        |
        (F.col("labour_force_participation_rate") > 100)
    )
    .count()
)


print(f"Rows         : {rows:,}")
print(f"Unique keys  : {keys:,}")
print(f"Invalid rates: {invalid_rates:,}")


if rows != keys:
    raise ValueError(
        "Duplicate ILOSTAT analytical keys found"
    )

if invalid_rates:
    raise ValueError(
        "ILOSTAT LFPR outside 0-100"
    )


print("ILOSTAT validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLASSIFY GEOGRAPHY
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "geo_type",
        F.when(
            F.col("iso3").isNotNull(),
            "Country"
        )
        .otherwise(
            "Unmapped reference area"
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
# SAVE SILVER PARENT LABOUR
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ilostat_parent_labour"
    )
)


saved_rows = (
    spark.table(
        "silver_ilostat_parent_labour"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ilostat_parent_labour row mismatch"
    )


print(
    "silver_ilostat_parent_labour "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
