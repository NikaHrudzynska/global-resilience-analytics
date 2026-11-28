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
# LOAD BRONZE VPP
# ------------------------------------------------------------

from pyspark.sql import functions as F


bronze_df = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_vpp"
)

country_ref = spark.table(
    "ref_ucdp_country"
)


print(f"Bronze VPP rows: {bronze_df.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLEAN PROTEST EVENT SCHEMA
# ------------------------------------------------------------

silver_df = (
    bronze_df
    .select(
        F.col("id")
            .cast("long")
            .alias("event_id"),

        F.col("year")
            .cast("int")
            .alias("year"),

        F.col("type_of_violence")
            .cast("int")
            .alias("type_of_violence"),

        F.col("country"),

        F.col("country_id")
            .cast("int")
            .alias("gwno"),

        F.to_date("date_start")
            .alias("event_date"),

        F.col("best")
            .cast("int")
            .alias("deaths_best"),

        F.col("low")
            .cast("int")
            .alias("deaths_low"),

        F.col("high")
            .cast("int")
            .alias("deaths_high")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD ISO3 AND EVENT DOMAIN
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
    .withColumn(
        "iso3", 
        F.col("entity_code")
    )

    .withColumn(
        "event_domain",
        F.lit("Violent political protest")
    )

    .withColumn(
        "non_ordered_fatality_bounds",
        (
            (F.col("deaths_low") > F.col("deaths_best"))
            |
            (F.col("deaths_best") > F.col("deaths_high"))
        )
    )

    .withColumn(
        "source",
        F.lit("UCDP")
    )

    .withColumn(
        "dataset",
        F.lit("Violent Political Protest GED")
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

non_ordered = (
    silver_df
    .filter(
        F.col("non_ordered_fatality_bounds")
    )
    .count()
)


print(f"Rows               : {rows:,}")
print(f"Unique events      : {unique_events:,}")
print(f"Unmapped geography : {unmapped:,}")
print(f"Negative deaths    : {negative_deaths:,}")
print(f"Non-ordered bounds : {non_ordered:,}")


if rows != unique_events:
    raise ValueError(
        "Duplicate VPP event IDs found"
    )

if unmapped:
    raise ValueError(
        "Unmapped VPP geographies found"
    )

if negative_deaths:
    raise ValueError(
        "Negative VPP fatality values found"
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE SILVER PROTEST EVENT
# ------------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "silver_ucdp_protest_event"
    )
)


saved_rows = (
    spark.table(
        "silver_ucdp_protest_event"
    )
    .count()
)


print(f"Source rows: {rows:,}")
print(f"Saved rows : {saved_rows:,}")


if saved_rows != rows:
    raise ValueError(
        "silver_ucdp_protest_event row mismatch"
    )


print(
    "silver_ucdp_protest_event "
    "created successfully"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
