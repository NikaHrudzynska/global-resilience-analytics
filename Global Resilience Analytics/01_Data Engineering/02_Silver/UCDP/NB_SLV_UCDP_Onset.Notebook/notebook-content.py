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
# LOAD BRONZE ONSET
# ------------------------------------------------------------

from pyspark.sql import functions as F


intra_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_onset_intrastate"
)

inter_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_onset_interstate"
)


print(f"Intrastate rows: {intra_df.count():,}")
print(f"Interstate rows : {inter_df.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# STANDARDIZE ONSET
# ------------------------------------------------------------

def clean_onset(df, onset_type):

    return (
        df
        .select(
            F.upper("abc").alias("iso3"),
            F.col("name").alias("country_name"),
            F.col("gwno_a").cast("int").alias("gwno"),
            F.col("year").cast("int").alias("year"),

            F.col("newconf").cast("int")
                .alias("new_conflict"),

            F.col("onset1").cast("int"),
            F.col("onset2").cast("int"),
            F.col("onset3").cast("int"),
            F.col("onset5").cast("int"),
            F.col("onset10").cast("int"),
            F.col("onset20").cast("int"),

            F.col("conflict_ids"),
            F.col("year_prev").cast("int")
                .alias("previous_year")
        )

        .withColumn(
            "onset_type",
            F.lit(onset_type)
        )
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# COMBINE AND AGGREGATE ONSET
# ------------------------------------------------------------

combined_df = (
    clean_onset(intra_df, "INTRASTATE")
    .unionByName(
        clean_onset(inter_df, "INTERSTATE")
    )
)


silver_df = (
    combined_df

    .groupBy(
        "iso3",
        "country_name",
        "gwno",
        "year",
        "onset_type"
    )

    .agg(
        F.sum("new_conflict")
            .alias("new_conflict_count"),

        F.sum("onset1")
            .alias("onset1_count"),

        F.sum("onset2")
            .alias("onset2_count"),

        F.sum("onset3")
            .alias("onset3_count"),

        F.sum("onset5")
            .alias("onset5_count"),

        F.sum("onset10")
            .alias("onset10_count"),

        F.sum("onset20")
            .alias("onset20_count"),

        F.array_join(
            F.sort_array(
                F.collect_set("conflict_ids")
            ),
            ", "
        ).alias("conflict_ids")
    )
)


print(
    f"Raw onset rows : {combined_df.count():,}"
)

print(
    f"Silver rows    : {silver_df.count():,}"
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
        "iso3",
        "year",
        "onset_type"
    )
    .distinct()
    .count()
)

null_iso3 = (
    silver_df
    .filter(F.col("iso3").isNull())
    .count()
)


print(f"Silver rows : {rows:,}")
print(f"Unique keys : {keys:,}")
print(f"NULL ISO3   : {null_iso3:,}")


if rows != keys:
    raise ValueError(
        "Duplicate onset country-year-type keys remain"
    )

if null_iso3:
    raise ValueError(
        "NULL onset ISO3 codes found"
    )


print("Onset validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER ONSET
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_onset_country_year"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_onset_country_year"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_onset_country_year row mismatch"
    )


print(
    "silver_ucdp_onset_country_year "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
