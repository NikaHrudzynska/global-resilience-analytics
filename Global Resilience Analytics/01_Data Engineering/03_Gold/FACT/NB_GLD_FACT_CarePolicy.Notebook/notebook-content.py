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

SOURCE_TABLE = "dbo_1.silver_ilo_care_policy"
TARGET_TABLE = "dbo.fact_care_policy"

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_code", "entity_key")
    .distinct()
)

indicator_df = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("source_system") == "ILOCARE")
    .select("indicator_key")
    .distinct()
)

required = {
    "iso3", "reference_year", "topic",
    "indicator_name", "indicator_value_id",
    "value_raw", "value_label",
    "source", "dataset", "run_id"
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing ILO Care columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD CARE POLICY FACT
# ------------------------------------------------------------

prepared_df = (
    source_df

    .select(
        F.upper(F.trim("iso3")).alias("entity_code"),
        F.col("reference_year").cast("int").alias("reference_year"),
        F.trim("topic").alias("topic"),
        F.trim("indicator_name").alias("indicator_name"),
        F.col("indicator_value_id").cast("long")
            .alias("indicator_value_id"),
        F.trim("value_raw").alias("value_raw"),
        F.trim("value_label").alias("value_label"),
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )

    .withColumn(
        "indicator_key",
        F.concat(
            F.lit("ILOCARE::ILOCARE_"),
            F.upper(
                F.substring(
                    F.sha2(
                        F.concat_ws(
                            "||",
                            F.coalesce("topic", F.lit("")),
                            F.col("indicator_name")
                        ),
                        256
                    ),
                    1,
                    16
                )
            )
        )
    )

    .withColumn(
        "value_numeric",
        F.when(
            F.col("value_raw").rlike(
                r"^-?\d+(\.\d+)?$"
            ),
            F.col("value_raw").cast("double")
        )
    )
)


fact_care_policy_df = (
    prepared_df

    .join(
        F.broadcast(entity_df),
        "entity_code",
        "inner"
    )

    .join(
        F.broadcast(indicator_df),
        "indicator_key",
        "inner"
    )

    .withColumn(
        "fact_key",
        F.concat_ws(
            "::",
            F.lit("FCP"),
            "entity_key",
            F.col("reference_year").cast("string"),
            "indicator_key",
            F.col("indicator_value_id").cast("string")
        )
    )

    .withColumn("created_at_utc", F.current_timestamp())

    .select(
        "fact_key",
        "entity_key",
        "reference_year",
        "indicator_key",
        "indicator_value_id",
        "topic",
        "value_raw",
        "value_numeric",
        "value_label",
        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)


source_rows = prepared_df.count()
fact_rows = fact_care_policy_df.count()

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

validation = (
    fact_care_policy_df

    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("fact_key").alias("grain"),
        F.countDistinct("entity_key").alias("entities"),
        F.countDistinct("indicator_key").alias("indicators"),
        F.min("reference_year").alias("min_year"),
        F.max("reference_year").alias("max_year"),

        F.sum(
            F.when(
                F.col("reference_year").isNull()
                | F.col("indicator_value_id").isNull()
                | F.col("value_raw").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_values")
    )

    .first()
)


checks = {
    "empty fact": validation["rows"] == 0,
    "dimension join row loss": validation["rows"] != source_rows,
    "duplicate business grain": validation["rows"] != validation["grain"],
    "missing required values": validation["missing_values"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Care policy validation failed: " + "; ".join(errors)
    )

print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Indicators: {validation['indicators']:,} | "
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

MERGE_KEYS = [
    "entity_key",
    "reference_year",
    "indicator_key",
    "indicator_value_id"
]

condition = " AND ".join(
    f"t.{key} = s.{key}" for key in MERGE_KEYS
)

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_care_policy_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_care_policy_df.alias("s"),
            condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    fact_care_policy_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} care-policy observations missing after MERGE"
    )

print("FACT CARE POLICY MERGED")
print(f"Target      : {TARGET_TABLE}")
print(f"Source rows : {validation['rows']:,}")
print(f"Target rows : {spark.table(TARGET_TABLE).count():,}")
print(f"Entities    : {validation['entities']:,}")
print(f"Indicators  : {validation['indicators']:,}")
print(f"Coverage    : {validation['min_year']}-{validation['max_year']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
