# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "68fb4a49-0ed3-4f0e-b219-472d4f685008",
# META       "default_lakehouse_name": "LH_Gold",
# META       "default_lakehouse_workspace_id": "1333b03d-6741-4bb3-a1e8-da2b90f99cab",
# META       "known_lakehouses": [
# META         {
# META           "id": "68fb4a49-0ed3-4f0e-b219-472d4f685008"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ------------------------------------------------------------
# SETTINGS AND READ
# ------------------------------------------------------------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

SOURCE_TABLE = "dbo_1.silver_unhabitat_housing"
TARGET_TABLE = "dbo.fact_housing"

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_code", "entity_key")
    .distinct()
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year", "year_key")
    .distinct()
)

indicator_df = (
    spark.table("dbo.dim_indicator")
    .select("indicator_key")
    .filter(F.col("indicator_key").startswith("UNHABITAT::"))
    .distinct()
)

required = {
    "geo_key", "iso3", "year", "indicator_code",
    "value_pct", "affordability_threshold_pct",
    "geography_type", "observation_status",
    "unit", "data_source", "footnote",
    "source", "dataset", "run_id"
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing housing columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD HOUSING FACT
# ------------------------------------------------------------

prepared_df = (
    source_df
    .select(
        F.upper(F.trim("geo_key")).alias("geo_key"),
        F.upper(F.trim("iso3")).alias("entity_code"),
        F.col("year").cast("int").alias("year"),
        F.concat(
            F.lit("UNHABITAT::"),
            F.upper(F.trim("indicator_code"))
        ).alias("indicator_key"),
        F.col("value_pct").cast("double").alias("value_pct"),
        F.col("affordability_threshold_pct")
            .cast("double").alias("affordability_threshold_pct"),
        "geography_type",
        "observation_status",
        "unit",
        "data_source",
        "footnote",
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .filter(F.col("value_pct").isNotNull())
)

fact_housing_df = (
    prepared_df
    .join(
        F.broadcast(
            entity_df.select(
                F.col("entity_code"),
                "entity_key"
            )
        ),
        "entity_code",
        "left"
    )
    .join(F.broadcast(date_df), "year", "left")
    .join(F.broadcast(indicator_df), "indicator_key", "left")
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::",
            F.lit("FHOU"),
            F.coalesce("geo_key", F.lit("UNKNOWN")),
            F.col("year").cast("string"),
            "indicator_key",
            F.coalesce(
                F.col("affordability_threshold_pct").cast("string"),
                F.lit("NO_THRESHOLD")
            )
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key",
        "geo_key",
        "entity_code",
        "entity_key",
        "year_key",
        "indicator_key",
        "value_pct",
        "affordability_threshold_pct",
        "geography_type",
        "observation_status",
        "unit",
        "data_source",
        "footnote",
        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)

# ------------------------------------------------------------
# CONSOLIDATE HOUSING OBSERVATIONS
# ------------------------------------------------------------

from pyspark.sql.window import Window

grain = [
    "fact_key",
    "geo_key",
    "entity_code",
    "entity_key",
    "year_key",
    "indicator_key",
    "affordability_threshold_pct",
    "geography_type",
    "unit"
]

# Select reported value when estimates conflict.
rank_window = Window.partitionBy("fact_key").orderBy(
    F.when(
        F.col("observation_status") == "Reported or unspecified",
        0
    ).otherwise(1),
    F.col("data_source")
)

selected_df = (
    fact_housing_df
    .withColumn("_rank", F.row_number().over(rank_window))
    .filter(F.col("_rank") == 1)
    .drop("_rank")
)

references_df = (
    fact_housing_df
    .groupBy("fact_key")
    .agg(
        F.concat_ws(
            " | ",
            F.array_sort(F.collect_set("data_source"))
        ).alias("all_data_sources"),

        F.concat_ws(
            " | ",
            F.array_sort(F.collect_set("footnote"))
        ).alias("all_footnotes"),

        F.concat_ws(
            " | ",
            F.array_sort(F.collect_set("observation_status"))
        ).alias("all_statuses")
    )
)

fact_housing_df = (
    selected_df
    .join(references_df, "fact_key")
    .drop("data_source", "footnote", "observation_status")
    .withColumnRenamed("all_data_sources", "data_source")
    .withColumnRenamed("all_footnotes", "footnote")
    .withColumnRenamed("all_statuses", "observation_status")
)


source_rows = prepared_df.count()
fact_rows = fact_housing_df.count()

print(f"Eligible observations : {source_rows:,}")
print(f"Fact observations     : {fact_rows:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

validation = (
    fact_housing_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("fact_key").alias("grain"),
        F.countDistinct("geo_key").alias("geographies"),
        F.countDistinct("indicator_key").alias("indicators"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),

        F.sum(F.when(
            F.col("value_pct").isNull()
            | ~F.col("value_pct").between(0, 100), 1
        ).otherwise(0)).alias("invalid_values"),

        F.sum(F.when(
            F.col("geo_key").isNull()
            | F.col("year_key").isNull()
            | F.col("indicator_key").isNull(), 1
        ).otherwise(0)).alias("missing_keys"),

        F.sum(F.when(
            F.col("entity_key").isNull(), 1
        ).otherwise(0)).alias("unmatched_entities"),

        F.sum(F.when(
            F.col("affordability_threshold_pct").isNotNull()
            & ~F.col("affordability_threshold_pct").between(0, 100),
            1
        ).otherwise(0)).alias("invalid_thresholds")
    )
    .first()
)

checks = {
    "empty fact": validation["rows"] == 0,
    "unexpected row increase": validation["rows"] > source_rows,
    "duplicate business grain": validation["rows"] != validation["grain"],
    "invalid percentages": validation["invalid_values"] > 0,
    "missing keys": validation["missing_keys"] > 0,
    "unmatched country entities": fact_housing_df.filter(
        F.col("entity_key").isNull()
        & (
            F.col("geography_type")
            != "Regional aggregate"
        )
    ).limit(1).count() > 0,
    "invalid thresholds": validation["invalid_thresholds"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError("Housing validation failed: " + "; ".join(errors))

print(
    f"Rows: {validation['rows']:,} | "
    f"Geographies: {validation['geographies']:,} | "
    f"Indicators: {validation['indicators']} | "
    f"Coverage: {validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# MERGE AND SUMMARIZE
# ------------------------------------------------------------


TARGET_TABLE = "dbo.fact_housing"

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_housing_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_housing_df.alias("s"),
            "t.fact_key = s.fact_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source observations exist after MERGE
missing_rows = (
    fact_housing_df.select("fact_key")
    .join(
        spark.table(TARGET_TABLE).select("fact_key"),
        "fact_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} housing observations missing after MERGE"
    )

saved_rows = spark.table(TARGET_TABLE).count()

print("FACT HOUSING MERGED")
print(f"Target      : {TARGET_TABLE}")
print(f"Source rows : {validation['rows']:,}")
print(f"Target rows : {saved_rows:,}")
print(f"Geographies : {validation['geographies']:,}")
print(f"Indicators  : {validation['indicators']}")
print(
    f"Coverage    : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
