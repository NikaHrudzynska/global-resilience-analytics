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
# LOAD BRONZE GED
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_ged"
)

country_ref = spark.table(
    "ref_ucdp_country"
)


print(f"GED rows: {bronze_df.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN EVENT SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("id").cast("long")
            .alias("event_id"),

        F.col("relid")
            .alias("event_relid"),

        F.col("year").cast("int")
            .alias("year"),

        F.col("type_of_violence").cast("int")
            .alias("type_of_violence"),

        F.col("conflict_new_id").cast("long")
            .alias("conflict_id"),

        "conflict_name",

        F.col("dyad_new_id").cast("long")
            .alias("dyad_id"),

        "dyad_name",

        F.col("side_a_new_id").cast("long")
            .alias("actor_a_id"),

        F.col("side_a")
            .alias("actor_a"),

        F.col("side_b_new_id").cast("long")
            .alias("actor_b_id"),

        F.col("side_b")
            .alias("actor_b"),

        "country",

        F.col("country_id").cast("int")
            .alias("gwno"),

        "region",

        F.to_date("date_start")
            .alias("date_start"),

        F.to_date("date_end")
            .alias("date_end"),

        "adm_1",
        "adm_2",

        F.col("latitude").cast("double")
            .alias("latitude"),

        F.col("longitude").cast("double")
            .alias("longitude"),

        F.col("where_prec").cast("int")
            .alias("geo_precision"),

        F.col("event_clarity").cast("int")
            .alias("event_clarity"),

        F.col("best").cast("int")
            .alias("deaths_best"),

        F.col("low").cast("int")
            .alias("deaths_low"),

        F.col("high").cast("int")
            .alias("deaths_high"),

        F.col("deaths_a").cast("int")
            .alias("deaths_a"),

        F.col("deaths_b").cast("int")
            .alias("deaths_b"),

        F.col("deaths_civilians").cast("int")
            .alias("civilian_deaths"),

        F.col("deaths_unknown").cast("int")
            .alias("unknown_deaths")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD COUNTRY AND VIOLENCE TYPE
# ------------------------------------------------------------

country_ref = spark.table(
    "ref_ucdp_country"
)


silver_df = (
    silver_df

    .join(
        F.broadcast(
            country_ref

            .filter(
                F.col("mapping_status")
                != "UNMAPPED"
            )

            .select(
                F.col("gwno")
                    .cast("int")
                    .alias("gwno"),

                F.col("gw_code")
                    .alias("ucdp_country_code"),

                F.col("canonical_entity_code")
                    .alias("entity_code")
            )
        ),
        on="gwno",
        how="left"
    )

    .withColumn(
        "violence_type",

        F.when(
            F.col("type_of_violence") == 1,
            F.lit("State-based")
        )

        .when(
            F.col("type_of_violence") == 2,
            F.lit("Non-state")
        )

        .when(
            F.col("type_of_violence") == 3,
            F.lit("One-sided")
        )

        .otherwise(
            F.lit("Other")
        )
    )

    .withColumn(
        "iso3",
        F.col("entity_code")
        )
    
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    silver_df

    .filter(
        F.col("ucdp_country_code").isin(
            "ALG",
            "BOS",
            "DRC",
            "NIG",
            "PHI",
            "YEM",
            "DRV"
        )
    )

    .select(
        "gwno",
        "ucdp_country_code",
        "entity_code",
        "iso3",
        "country"
    )

    .distinct()

    .orderBy(
        "ucdp_country_code"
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

unique_events = (
    silver_df
    .select("event_id")
    .distinct()
    .count()
)

unmapped = (
    silver_df
    .filter(F.col("iso3").isNull())
    .count()
)

negative_deaths = (
    silver_df
    .filter(
        (F.col("deaths_best") < 0)
        | (F.col("deaths_low") < 0)
        | (F.col("deaths_high") < 0)
    )
    .count()
)

uncertain_bounds = (
    silver_df
    .filter(
        (F.col("deaths_low") > F.col("deaths_best"))
        | (F.col("deaths_best") > F.col("deaths_high"))
    )
    .count()
)


print(f"Rows               : {rows:,}")
print(f"Unique events      : {unique_events:,}")
print(f"Unmapped geography : {unmapped:,}")
print(f"Negative deaths    : {negative_deaths:,}")
print(f"Non-ordered bounds : {uncertain_bounds:,}")


if rows != unique_events:
    raise ValueError(
        "Duplicate event IDs found"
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
# CHECK UNMAPPED GEOGRAPHIES
# ------------------------------------------------------------

display(
    silver_df
    .filter(F.col("iso3").isNull())
    .select(
        "gwno",
        "country"
    )
    .distinct()
    .orderBy("country")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CHECK NON-ORDERED FATALITY BOUNDS
# ------------------------------------------------------------

display(
    silver_df
    .filter(
        (F.col("deaths_low") > F.col("deaths_best"))
        | (F.col("deaths_best") > F.col("deaths_high"))
    )
    .groupBy("event_clarity")
    .count()
    .orderBy("event_clarity")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE NON-ORDERED BOUNDS
# ------------------------------------------------------------

display(
    silver_df
    .filter(
        (F.col("deaths_low") > F.col("deaths_best"))
        |
        (F.col("deaths_best") > F.col("deaths_high"))
    )
    .groupBy(
        "event_clarity"
    )
    .agg(
        F.count("*").alias("rows"),

        F.sum(
            F.when(
                F.col("deaths_low") > F.col("deaths_best"),
                1
            ).otherwise(0)
        ).alias("low_gt_best"),

        F.sum(
            F.when(
                F.col("deaths_best") > F.col("deaths_high"),
                1
            ).otherwise(0)
        ).alias("best_gt_high")
    )
    .orderBy("event_clarity")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    silver_df
    .filter(
        (F.col("deaths_low") > F.col("deaths_best"))
        |
        (F.col("deaths_best") > F.col("deaths_high"))
    )
    .select(
        "event_id",
        "event_clarity",
        "country",
        "year",
        "deaths_low",
        "deaths_best",
        "deaths_high"
    )
    .limit(20)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD DATA QUALITY FLAG
# ------------------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "non_ordered_fatality_bounds",
        (
            (F.col("deaths_low") > F.col("deaths_best"))
            |
            (F.col("deaths_best") > F.col("deaths_high"))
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
# SAVE SILVER EVENT
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_ucdp_event")
)


saved_rows = (
    spark.table("silver_ucdp_event")
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_event row mismatch"
    )


print("silver_ucdp_event created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
