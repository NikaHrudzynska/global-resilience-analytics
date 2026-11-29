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
from functools import reduce

TARGET_TABLE = "dbo.dim_source"

FACT_TABLES = [
    row.tableName
    for row in spark.sql("SHOW TABLES IN dbo").collect()
    if row.tableName.startswith("fact_")
]

source_tables = []

for table_name in FACT_TABLES:
    df = spark.table(f"dbo.{table_name}")

    if {"source_system", "source_dataset"}.issubset(df.columns):
        source_tables.append(table_name)

if not source_tables:
    raise ValueError("No Gold Facts with source lineage found")

print(f"Source tables: {len(source_tables)}")
print(f"Target       : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD SOURCE DIMENSION
# ------------------------------------------------------------

source_frames = []

for table_name in source_tables:
    df = spark.table(f"dbo.{table_name}")

    source_frames.append(
        df.select(
            F.upper(F.trim("source_system")).alias("source_system"),
            F.trim("source_dataset").alias("source_dataset"),
            (
                F.col("source_run_id").cast("string")
                if "source_run_id" in df.columns
                else F.lit(None).cast("string")
            ).alias("source_run_id")
        )
    )

source_df = reduce(
    lambda a, b: a.unionByName(b),
    source_frames
)

dim_source_df = (
    source_df
    .filter(
        F.col("source_system").isNotNull()
        & F.col("source_dataset").isNotNull()
        & (F.length("source_system") > 0)
        & (F.length("source_dataset") > 0)
    )
    .groupBy("source_system", "source_dataset")
    .agg(
        F.array_sort(
            F.collect_set("source_run_id")
        ).alias("observed_run_ids")
    )
    .withColumn(
        "source_key",
        F.concat(
            F.lit("SRC_"),
            F.upper(
                F.substring(
                    F.sha2(
                        F.concat_ws(
                            "||",
                            "source_system",
                            "source_dataset"
                        ),
                        256
                    ),
                    1,
                    20
                )
            )
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "source_key",
        "source_system",
        "source_dataset",
        "observed_run_ids",
        "created_at_utc"
    )
)

print(f"Sources: {dim_source_df.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

validation = dim_source_df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("source_key").alias("unique_keys"),
    F.countDistinct(
        F.struct("source_system", "source_dataset")
    ).alias("unique_sources")
).first()

checks = {
    "empty dimension": validation["rows"] == 0,
    "duplicate source keys":
        validation["rows"] != validation["unique_keys"],
    "duplicate source grain":
        validation["rows"] != validation["unique_sources"]
}

errors = [k for k, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Source dimension validation failed: " + "; ".join(errors)
    )

print(f"Validated sources: {validation['rows']:,}")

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
    dim_source_df.write.format("delta").saveAsTable(TARGET_TABLE)
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_source_df.alias("s"),
            "t.source_key = s.source_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    dim_source_df.select("source_key")
    .join(
        spark.table(TARGET_TABLE).select("source_key"),
        "source_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} sources missing after MERGE")

print("DIM SOURCE MERGED")
print(f"Target  : {TARGET_TABLE}")
print(f"Sources : {spark.table(TARGET_TABLE).count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
