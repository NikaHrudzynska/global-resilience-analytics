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

SOURCE_TABLE = "dbo_1.silver_idmc_displacement_demography"
TARGET_TABLE = "dbo.fact_internal_displacement_demography"

AGE_COLUMNS = [
    "age_0_4", "age_5_11", "age_12_17",
    "age_18_59", "age_60_plus"
]

MEASURES = AGE_COLUMNS + ["displaced_population"]

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_key", F.col("entity_code").alias("iso3"))
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year_key", "year")
)

population_df = (
    spark.table("dbo.dim_population_group")
    .select(
        "population_group_key", "sex", "age_group",
        "wealth_quintile", "household_type",
        "children_category", "population_type"
    )
)

required = {"iso3", "year", "sex", "cause", *MEASURES}
missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing IDMC columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD DISPLACEMENT DEMOGRAPHY FACT
# ------------------------------------------------------------

def norm(c):
    return F.upper(
        F.regexp_replace(
            F.trim(F.col(c).cast("string")),
            r"[^A-Za-z0-9]+", "_"
        )
    )


population_keys = [
    "sex", "age_group", "wealth_quintile",
    "household_type", "children_category",
    "population_type"
]


age_values = F.array(*[
    F.struct(
        F.lit(
            c.replace("age_", "").upper()
            if c != "displaced_population"
            else "TOTAL"
        ).alias("age_group"),
        F.col(c).cast("long").alias("value")
    )
    for c in MEASURES
])


prepared_df = (
    source_df
    .select(
        norm("iso3").alias("iso3"),
        F.col("year").cast("int").alias("year"),
        norm("sex").alias("sex"),
        norm("cause").alias("cause"),
        age_values.alias("age_values"),
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .withColumn(
        "sex",
        F.when(
            F.col("sex").isin(
                "BOTH_SEXES", "BOTH_SEX", "ALL_SEXES"
            ),
            "TOTAL"
        ).otherwise(F.col("sex"))
    )
    .withColumn("observation", F.explode("age_values"))
    .select(
        "iso3", "year", "sex", "cause",
        F.col("observation.age_group").alias("age_group"),
        F.col("observation.value").alias("value"),
        "source_system", "source_dataset", "source_run_id"
    )
    .filter(F.col("value").isNotNull())
    .withColumn("wealth_quintile", F.lit("TOTAL"))
    .withColumn("household_type", F.lit("TOTAL"))
    .withColumn("children_category", F.lit("TOTAL"))
    .withColumn(
        "population_type",
        F.concat(
            F.lit("IDMC_"),
            F.col("cause"),
            F.lit("_DISPLACED_POPULATION")
        )
    )
)


fact_displacement_demography_df = (
    prepared_df
    .join(F.broadcast(entity_df), "iso3")
    .join(F.broadcast(date_df), "year")
    .join(F.broadcast(population_df), population_keys)
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::", F.lit("FDD"),
            "entity_key", "year_key", "population_group_key"
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key", "entity_key", "year_key",
        "population_group_key", "value",
        "source_system", "source_dataset",
        "source_run_id", "created_at_utc"
    )
)


source_rows = prepared_df.count()
fact_rows = fact_displacement_demography_df.count()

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
    fact_displacement_demography_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct(
            F.struct(
                "entity_key", "year_key",
                "population_group_key"
            )
        ).alias("grain"),
        F.countDistinct("entity_key").alias("entities"),
        F.countDistinct("population_group_key").alias("groups"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),
        F.sum(
            F.when(F.col("value") < 0, 1).otherwise(0)
        ).alias("negative_values")
    )
    .first()
)


null_keys = (
    fact_displacement_demography_df
    .filter(
        F.col("entity_key").isNull()
        | F.col("year_key").isNull()
        | F.col("population_group_key").isNull()
    )
    .limit(1)
    .count()
)

if null_keys:
    raise ValueError("NULL fact keys found")


checks = {
    "empty fact": validation["rows"] == 0,
    "dimension join row loss": validation["rows"] != source_rows,
    "duplicate business grain": validation["rows"] != validation["grain"],
    "negative values": validation["negative_values"] > 0
}


errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError("Displacement demography validation failed: "
                     + "; ".join(errors))


print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Groups: {validation['groups']:,} | "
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
    "entity_key", "year_key", "population_group_key"
]

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_displacement_demography_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_displacement_demography_df.alias("s"),
            """
            t.entity_key = s.entity_key
            AND t.year_key = s.year_key
            AND t.population_group_key = s.population_group_key
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

missing_rows = (
    fact_displacement_demography_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS, "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} observations missing after MERGE")

print("FACT DISPLACEMENT DEMOGRAPHY MERGED")
print(f"Target      : {TARGET_TABLE}")
print(f"Source rows : {validation['rows']:,}")
print(f"Target rows : {spark.table(TARGET_TABLE).count():,}")
print(f"Entities    : {validation['entities']:,}")
print(f"Groups      : {validation['groups']:,}")
print(f"Coverage    : {validation['min_year']}-{validation['max_year']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
