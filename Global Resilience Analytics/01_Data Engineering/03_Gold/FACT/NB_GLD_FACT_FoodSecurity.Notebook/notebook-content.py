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

SOURCE_TABLE = "dbo_1.silver_faostat_food_security"
TARGET_TABLE = "dbo.fact_food_security"

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select(
        F.upper(F.trim("entity_code")).alias("iso3"),
        "entity_key"
    )
)

indicator_df = (
    spark.table("dbo.dim_indicator")
    .filter(F.upper(F.col("source_system")) == "FAOSTAT")
    .select(
        F.col("indicator_code").cast("string").alias("indicator_code"),
        "indicator_key"
    )
)

required = {
    "iso3", "period", "period_start", "period_end",
    "indicator_code", "population_group", "value",
    "unit", "flag", "note", "source", "dataset", "run_id"
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing FAOSTAT columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD FOOD SECURITY FACT
# ------------------------------------------------------------

prepared_df = (
    source_df
    .select(
        F.upper(F.trim("iso3")).alias("iso3"),
        F.trim("period").alias("period"),
        F.col("period_start").cast("int").alias("period_start"),
        F.col("period_end").cast("int").alias("period_end"),
        F.regexp_replace(
            F.col("indicator_code").cast("string"),
            r"([FM])$",
            ""
        ).alias("indicator_code"),
        F.upper(
            F.regexp_replace(
                F.trim("population_group"),
                r"[^A-Za-z0-9]+", "_"
            )
        ).alias("population_group"),
        F.col("value").cast("double").alias("value"),
        "unit", "flag", "note",
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .filter(F.col("value").isNotNull())
)

fact_food_security_df = (
    prepared_df
    .join(F.broadcast(entity_df), "iso3", "inner")
    .join(F.broadcast(indicator_df), "indicator_code", "inner")
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::", F.lit("FFS"),
            "entity_key", "period",
            "indicator_key", "population_group"
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key", "entity_key", "indicator_key",
        "period", "period_start", "period_end",
        "population_group", "value", "unit",
        "flag", "note",
        "source_system", "source_dataset",
        "source_run_id", "created_at_utc"
    )
)

source_rows = prepared_df.count()
fact_rows = fact_food_security_df.count()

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
    fact_food_security_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("fact_key").alias("grain"),
        F.countDistinct("entity_key").alias("entities"),
        F.countDistinct("indicator_key").alias("indicators"),
        F.countDistinct("period").alias("periods"),
        F.min("period_start").alias("min_year"),
        F.max("period_end").alias("max_year"),
        F.sum(F.when(
            F.col("value").isNull()
            | ~F.col("value").between(0, 100), 1
        ).otherwise(0)).alias("invalid_values"),
        F.sum(F.when(
            F.col("period_start").isNull()
            | F.col("period_end").isNull()
            | (F.col("period_start") > F.col("period_end")), 1
        ).otherwise(0)).alias("invalid_periods")
    )
    .first()
)

checks = {
    "empty fact": validation["rows"] == 0,
    "dimension join mismatch": validation["rows"] != source_rows,
    "duplicate business grain": validation["rows"] != validation["grain"],
    "invalid prevalence values": validation["invalid_values"] > 0,
    "invalid periods": validation["invalid_periods"] > 0
}

errors = [k for k, failed in checks.items() if failed]

if errors:
    raise ValueError("Food security validation failed: " + "; ".join(errors))

print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Indicators: {validation['indicators']} | "
    f"Periods: {validation['periods']} | "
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

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_food_security_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_food_security_df.alias("s"),
            "t.fact_key = s.fact_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    fact_food_security_df.select("fact_key")
    .join(
        spark.table(TARGET_TABLE).select("fact_key"),
        "fact_key", "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} food-security rows missing after MERGE")

print("FACT FOOD SECURITY MERGED")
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
