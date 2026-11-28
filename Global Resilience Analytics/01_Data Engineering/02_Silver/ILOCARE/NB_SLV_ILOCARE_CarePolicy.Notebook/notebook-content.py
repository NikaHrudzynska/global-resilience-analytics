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
    "LH_Bronze.dbo.bronze_ilo_care_policy"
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
# PROFILE POLICY VALUES
# ------------------------------------------------------------

display(
    bronze_df
    .select(
        "topic",
        "indicator",
        "indicator_raw_value",
        "indicator_value"
    )
    .distinct()
    .orderBy(
        "topic",
        "indicator"
    )
    .limit(100)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN CARE POLICY SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.upper(
            F.trim("iso3code")
        ).alias("iso3"),

        F.col("country")
            .alias("country_name"),

        F.col("year")
            .cast("int")
            .alias("reference_year"),

        F.col("topic"),

        F.col("indicator")
            .alias("indicator_name"),

        F.col("indicator_value_id")
            .cast("long")
            .alias("indicator_value_id"),

        F.col("indicator_raw_value")
            .alias("value_raw"),

        F.col("indicator_value")
            .alias("value_label"),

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
# ADD NUMERIC VALUE
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "value_numeric",

        F.when(
            F.trim("value_raw").rlike(
                r"^-?[0-9]+([.][0-9]+)?$"
            ),

            F.trim("value_raw")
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
# CLASSIFY VALUE TYPE
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "value_type",

        F.when(
            F.col("value_numeric").isNotNull(),
            "Numeric"
        )
        .otherwise(
            "Categorical"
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
# VALIDATE GEOGRAPHIES
# ------------------------------------------------------------

ref_country = (
    spark.table("ref_country")
    .select("iso3")
    .distinct()
)


unmapped_df = (
    silver_df
    .select(
        "iso3",
        "country_name"
    )
    .distinct()

    .join(
        ref_country,
        on="iso3",
        how="left_anti"
    )
)


unmapped = unmapped_df.count()


print(
    f"ISO3 not in ref_country: "
    f"{unmapped:,}"
)


display(
    unmapped_df
    .orderBy("country_name")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE BUSINESS GRAIN
# ------------------------------------------------------------

rows = silver_df.count()

keys = (
    silver_df
    .select(
        "iso3",
        "reference_year",
        "topic",
        "indicator_name",
        "indicator_value_id"
    )
    .distinct()
    .count()
)

null_iso3 = (
    silver_df
    .filter(
        F.col("iso3").isNull()
    )
    .count()
)

null_years = (
    silver_df
    .filter(
        F.col("reference_year").isNull()
    )
    .count()
)

null_indicators = (
    silver_df
    .filter(
        F.col("indicator_name").isNull()
    )
    .count()
)


print(f"Rows            : {rows:,}")
print(f"Unique keys     : {keys:,}")
print(f"NULL ISO3       : {null_iso3:,}")
print(f"NULL years      : {null_years:,}")
print(f"NULL indicators : {null_indicators:,}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK DUPLICATES
# ------------------------------------------------------------

duplicates_df = (
    silver_df
    .groupBy(
        "iso3",
        "reference_year",
        "topic",
        "indicator_name",
        "indicator_value_id"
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
    f"Duplicate policy keys: "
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
# SAVE SILVER CARE POLICY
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
        "silver_ilo_care_policy"
    )
)


saved_rows = (
    spark.table(
        "silver_ilo_care_policy"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ilo_care_policy row mismatch"
    )


print(
    "silver_ilo_care_policy "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
