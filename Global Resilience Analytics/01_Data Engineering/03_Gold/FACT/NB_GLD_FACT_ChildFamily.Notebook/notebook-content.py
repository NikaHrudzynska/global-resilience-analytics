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

SOURCE_TABLE = "dbo_1.silver_unicef_child_social_protection"
TARGET_TABLE = "dbo.fact_child_social_protection"

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_key", "entity_code")
    .distinct()
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year_key", "year")
    .distinct()
)

indicator_df = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("source_system") == "UNICEF")
    .select("indicator_key", "indicator_code")
    .distinct()
)

required = {
    "iso3", "year", "indicator_code",
    "child_social_protection_coverage_pct",
    "unit", "observation_status", "data_source",
    "observation_footnote", "portal_indicator_code",
    "sdmx_indicator_code", "source", "dataset", "run_id"
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing UNICEF columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD CHILD FAMILY FACT
# ------------------------------------------------------------

prepared_df = (
    source_df
    .select(
        F.upper(F.trim("iso3")).alias("entity_code"),
        F.col("year").cast("int").alias("year"),
        F.upper(F.trim("indicator_code")).alias("indicator_code"),
        F.col("child_social_protection_coverage_pct")
            .cast("double").alias("value_pct"),
        "unit",
        "observation_status",
        "data_source",
        "observation_footnote",
        "portal_indicator_code",
        "sdmx_indicator_code",
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .filter(F.col("value_pct").isNotNull())
)

fact_child_family_df = (
    prepared_df
    .join(
        F.broadcast(
            entity_df.select(
                "entity_key",
                "entity_code"
            )
        ),
        "entity_code",
        "inner"
    )
    .join(F.broadcast(date_df), "year", "inner")
    .join(
        F.broadcast(indicator_df),
        "indicator_code",
        "inner"
    )
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::", F.lit("FCF"),
            "entity_key", "year_key", "indicator_key"
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key",
        "entity_key",
        "year_key",
        "indicator_key",
        "value_pct",
        "unit",
        "observation_status",
        "data_source",
        "observation_footnote",
        "portal_indicator_code",
        "sdmx_indicator_code",
        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)

source_rows = prepared_df.count()
fact_rows = fact_child_family_df.count()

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
    fact_child_family_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("fact_key").alias("grain"),
        F.countDistinct("entity_key").alias("entities"),
        F.countDistinct("indicator_key").alias("indicators"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),
        F.sum(
            F.when(
                ~F.col("value_pct").between(0, 100),
                1
            ).otherwise(0)
        ).alias("invalid_values")
    )
    .first()
)

checks = {
    "empty fact": validation["rows"] == 0,
    "dimension join row loss": validation["rows"] != source_rows,
    "duplicate business grain": validation["rows"] != validation["grain"],
    "invalid percentages": validation["invalid_values"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Child family validation failed: " + "; ".join(errors)
    )

print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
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

MERGE_KEYS = ["entity_key", "year_key", "indicator_key"]

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_child_family_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_child_family_df.alias("s"),
            """
            t.entity_key = s.entity_key
            AND t.year_key = s.year_key
            AND t.indicator_key = s.indicator_key
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    fact_child_family_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} child-family observations missing after MERGE"
    )

print("FACT CHILD FAMILY MERGED")
print(f"Target      : {TARGET_TABLE}")
print(f"Source rows : {validation['rows']:,}")
print(f"Target rows : {spark.table(TARGET_TABLE).count():,}")
print(f"Entities    : {validation['entities']:,}")
print(f"Indicators  : {validation['indicators']}")
print(f"Coverage    : {validation['min_year']}-{validation['max_year']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
