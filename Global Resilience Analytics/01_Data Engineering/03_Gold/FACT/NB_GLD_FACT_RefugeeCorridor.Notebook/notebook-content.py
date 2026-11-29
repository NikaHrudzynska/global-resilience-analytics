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

SOURCE_TABLE = "dbo_1.silver_unhcr_forced_displacement"
TARGET_TABLE = "dbo.fact_forced_displacement_corridor"

MEASURES = [
    "refugees",
    "asylum_seekers",
    "other_international_protection",
    "returned_refugees",
    "forced_displacement_total"
]

SPECIAL_CODES = ["UNK", "XXA"]
ENTITY_ALIASES = {"TIB": "HIST_TBT"}

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_code", "entity_key")
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year", "year_key")
)

required = {
    "origin_iso3", "asylum_iso3", "year",
    "source", "dataset", "run_id", *MEASURES
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing UNHCR columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD REFUGEE CORRIDOR FACT
# ------------------------------------------------------------

def normalize(c):
    return F.upper(F.trim(F.col(c).cast("string")))


def canonical(c):
    return F.when(
        F.col(c) == "TIB",
        F.lit("HIST_TBT")
    ).otherwise(F.col(c))


prepared_df = (
    source_df
    .select(
        normalize("origin_iso3").alias("origin_iso3"),
        normalize("asylum_iso3").alias("asylum_iso3"),
        F.col("year").cast("int").alias("year"),
        *[F.col(c).cast("long").alias(c) for c in MEASURES],
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .withColumn(
        "origin_entity_code",
        canonical("origin_iso3")
    )
    .withColumn(
        "asylum_entity_code",
        canonical("asylum_iso3")
    )
)


origin_df = entity_df.select(
    F.col("entity_code").alias("origin_entity_code"),
    F.col("entity_key").alias("origin_entity_key")
)

asylum_df = entity_df.select(
    F.col("entity_code").alias("asylum_entity_code"),
    F.col("entity_key").alias("asylum_entity_key")
)


fact_refugee_corridor_df = (
    prepared_df
    .join(F.broadcast(origin_df), "origin_entity_code", "left")
    .join(F.broadcast(asylum_df), "asylum_entity_code", "left")
    .join(F.broadcast(date_df), "year", "left")
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::", F.lit("FRC"),
            "origin_iso3", "asylum_iso3",
            F.col("year").cast("string")
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key",
        "origin_iso3", "asylum_iso3",
        "origin_entity_key", "asylum_entity_key",
        "year_key",
        *MEASURES,
        "source_system", "source_dataset",
        "source_run_id", "created_at_utc"
    )
)


source_rows = prepared_df.count()
fact_rows = fact_refugee_corridor_df.count()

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

invalid_geo = (
    fact_refugee_corridor_df
    .filter(
        (
            F.col("origin_entity_key").isNull()
            & ~F.col("origin_iso3").isin(SPECIAL_CODES)
        )
        |
        (
            F.col("asylum_entity_key").isNull()
            & ~F.col("asylum_iso3").isin(SPECIAL_CODES)
        )
    )
    .count()
)


negative_value = F.greatest(*[
    F.when(F.col(c) < 0, 1).otherwise(0)
    for c in MEASURES
])


validation = (
    fact_refugee_corridor_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("fact_key").alias("grain"),
        F.countDistinct("origin_iso3").alias("origins"),
        F.countDistinct("asylum_iso3").alias("destinations"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),
        F.sum(
            F.when(
                F.col("year_key").isNull(), 1
            ).otherwise(0)
        ).alias("missing_years"),
        F.sum(negative_value).alias("negative_values")
    )
    .first()
)


checks = {
    "empty fact": validation["rows"] == 0,
    "row mismatch": validation["rows"] != source_rows,
    "duplicate corridor-year": validation["rows"] != validation["grain"],
    "unmatched geography": invalid_geo > 0,
    "unmatched years": validation["missing_years"] > 0,
    "negative values": validation["negative_values"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Refugee corridor validation failed: "
        + "; ".join(errors)
    )

print(
    f"Rows: {validation['rows']:,} | "
    f"Origins: {validation['origins']:,} | "
    f"Destinations: {validation['destinations']:,} | "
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
        fact_refugee_corridor_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_refugee_corridor_df.alias("s"),
            "t.fact_key = s.fact_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


missing_rows = (
    fact_refugee_corridor_df.select("fact_key")
    .join(
        spark.table(TARGET_TABLE).select("fact_key"),
        "fact_key", "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} corridor observations missing after MERGE"
    )


print("FACT REFUGEE CORRIDOR MERGED")
print(f"Target       : {TARGET_TABLE}")
print(f"Source rows  : {validation['rows']:,}")
print(f"Target rows  : {spark.table(TARGET_TABLE).count():,}")
print(f"Origins      : {validation['origins']:,}")
print(f"Destinations : {validation['destinations']:,}")
print(
    f"Coverage     : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
