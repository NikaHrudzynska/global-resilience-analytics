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

SOURCE_TABLE = "dbo_1.silver_idmc_displacement"
TARGET_TABLE = "dbo.fact_internal_displacement_country_year"

MEASURES = [
    "conflict_idp_stock",
    "conflict_new_displacements",
    "disaster_idp_stock",
    "disaster_new_displacements"
]

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_key", F.col("entity_code").alias("iso3"))
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year_key", "year")
)

required = {"iso3", "year", "source", "dataset", "run_id", *MEASURES}
missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD DISPLACEMENT FACT
# ------------------------------------------------------------

prepared_df = (
    source_df
    .select(
        F.upper(F.trim("iso3")).alias("iso3"),
        F.col("year").cast("int").alias("year"),
        *[F.col(c).cast("long").alias(c) for c in MEASURES],
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .filter(F.col("iso3").isNotNull() & F.col("year").isNotNull())
)

fact_displacement_df = (
    prepared_df
    .join(F.broadcast(entity_df), "iso3")
    .join(F.broadcast(date_df), "year")
    .withColumn(
        "fact_key",
        F.concat_ws("::", F.lit("FDY"), "entity_key", "year_key")
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key", "entity_key", "year_key",
        *MEASURES,
        "source_system", "source_dataset",
        "source_run_id", "created_at_utc"
    )
)

source_rows = prepared_df.count()
fact_rows = fact_displacement_df.count()

print(f"Source rows : {source_rows:,}")
print(f"Fact rows   : {fact_rows:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

invalid_value = F.greatest(
    *[
        F.when(F.col(c) < 0, 1).otherwise(0)
        for c in MEASURES
    ]
)

validation = (
    fact_displacement_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct(
            F.struct("entity_key", "year_key")
        ).alias("grain"),
        F.countDistinct("entity_key").alias("entities"),
        F.countDistinct("year_key").alias("years"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),
        F.sum(invalid_value).alias("negative_values")
    )
    .first()
)

checks = {
    "empty fact": validation["rows"] == 0,
    "dimension join row loss": validation["rows"] != source_rows,
    "duplicate business grain": validation["rows"] != validation["grain"],
    "negative displacement values": validation["negative_values"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError("Displacement validation failed: " + "; ".join(errors))

print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Years: {validation['years']} | "
    f"Coverage: {validation['min_year']}-{validation['max_year']}"
)

display(
    fact_displacement_df
    .select(*MEASURES)
    .summary("count", "min", "max")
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

MERGE_KEYS = ["entity_key", "year_key"]

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_displacement_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_displacement_df.alias("s"),
            "t.entity_key = s.entity_key AND t.year_key = s.year_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    fact_displacement_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} displacement rows missing after MERGE")

print("FACT DISPLACEMENT COUNTRY YEAR MERGED")
print(f"Target      : {TARGET_TABLE}")
print(f"Source rows : {validation['rows']:,}")
print(f"Target rows : {spark.table(TARGET_TABLE).count():,}")
print(f"Entities    : {validation['entities']:,}")
print(f"Coverage    : {validation['min_year']}-{validation['max_year']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
