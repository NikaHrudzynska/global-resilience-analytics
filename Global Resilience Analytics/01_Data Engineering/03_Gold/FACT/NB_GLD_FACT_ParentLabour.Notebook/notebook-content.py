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

SOURCE_TABLE = "dbo_1.silver_ilostat_parent_labour"
TARGET_TABLE = "dbo.fact_parent_labour"

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_key", "entity_code")
    .distinct()
)

country_df = (
    spark.table("dbo.dim_country")
    .select("iso3", "country_name")
    .distinct()
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year", "year_key")
    .distinct()
)

indicator_df = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("source_system") == "ILOSTAT")
    .select("indicator_key", "indicator_code")
    .distinct()
)

population_df = (
    spark.table("dbo.dim_population_group")
    .select(
        "population_group_key",
        "sex", "age_group", "wealth_quintile",
        "household_type", "children_category",
        "population_type"
    )
    .distinct()
)

required = {
    "country_name", "year", "sex",
    "household_type", "children_under_6",
    "indicator_code", "labour_force_participation_rate",
    "observation_status", "source_detail",
    "source", "dataset", "run_id"
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing ILOSTAT columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD PARENT LABOUR FACT
# ------------------------------------------------------------

def norm(c):
    return F.upper(
        F.regexp_replace(
            F.trim(
                F.coalesce(
                    F.col(c).cast("string"),
                    F.lit("TOTAL")
                )
            ),
            r"[^A-Za-z0-9]+",
            "_"
        )
    )


population_keys = [
    "sex", "age_group", "wealth_quintile",
    "household_type", "children_category",
    "population_type"
]


# Prepare source observations
prepared_df = (
    source_df
    .select(
        F.trim("country_name").alias("country_name"),
        (
            F.upper(F.trim("iso3"))
            if "iso3" in source_df.columns
            else F.lit(None).cast("string")
        ).alias("iso3"),
        F.col("year").cast("int").alias("year"),
        norm("sex").alias("sex"),
        norm("household_type").alias("household_type"),
        norm("children_under_6").alias("children_category"),
        F.upper(F.trim("indicator_code")).alias("indicator_code"),
        F.col("labour_force_participation_rate")
            .cast("double").alias("labour_force_participation_rate"),
        "observation_status",
        "source_detail",
        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )
    .filter(
        F.col("labour_force_participation_rate").isNotNull()
    )
    .withColumn("age_group", F.lit("WORKING_AGE_25_54"))
    .withColumn("wealth_quintile", F.lit("TOTAL"))
    .withColumn("population_type", F.lit("PARENT_LABOUR_CONTEXT"))
    .withColumn(
        "indicator_key",
        F.concat(F.lit("ILOSTAT::"), F.col("indicator_code"))
    )
)


# Resolve country ISO3 only when missing
country_lookup_df = (
    country_df
    .select(
        norm("country_name").alias("country_name_key"),
        F.col("iso3").alias("mapped_iso3")
    )
    .dropDuplicates(["country_name_key"])
)


prepared_df = (
    prepared_df
    .withColumn("country_name_key", norm("country_name"))
    .join(
        F.broadcast(country_lookup_df),
        "country_name_key",
        "left"
    )
    .withColumn(
        "iso3",
        F.coalesce(
            F.col("iso3"),
            F.col("mapped_iso3"),
            F.when(
                F.col("country_name") == "Wallis and Futuna",
                F.lit("WLF")
            )
        )
    )
    .drop("country_name_key", "mapped_iso3")
)


# Join Gold dimensions
fact_parent_labour_df = (
    prepared_df
    .join(
        F.broadcast(
            entity_df.select(
                "entity_key",
                F.col("entity_code").alias("iso3")
            )
        ),
        "iso3",
        "inner"
    )
    .join(F.broadcast(date_df), "year", "inner")
    .join(F.broadcast(indicator_df), "indicator_key", "inner")
    .join(
        F.broadcast(population_df),
        population_keys,
        "inner"
    )
    .withColumn(
        "fact_key",
        F.concat_ws(
            "::",
            F.lit("FPL"),
            "entity_key",
            "year_key",
            "indicator_key",
            "population_group_key"
        )
    )
    .withColumn("created_at_utc", F.current_timestamp())
    .select(
        "fact_key",
        "entity_key",
        "year_key",
        "indicator_key",
        "population_group_key",
        "labour_force_participation_rate",
        "observation_status",
        "source_detail",
        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)


source_rows = prepared_df.count()
fact_rows = fact_parent_labour_df.count()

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
    fact_parent_labour_df
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("fact_key").alias("grain"),
        F.countDistinct("entity_key").alias("entities"),
        F.countDistinct("population_group_key").alias("groups"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),
        F.sum(
            F.when(
                ~F.col("labour_force_participation_rate")
                    .between(0, 100),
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
    "invalid participation rates": validation["invalid_values"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Parent labour validation failed: "
        + "; ".join(errors)
    )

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
    "entity_key", "year_key",
    "indicator_key", "population_group_key"
]

if not spark.catalog.tableExists(TARGET_TABLE):

    (
        fact_parent_labour_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )

else:

    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_parent_labour_df.alias("s"),
            """
            t.entity_key = s.entity_key
            AND t.year_key = s.year_key
            AND t.indicator_key = s.indicator_key
            AND t.population_group_key = s.population_group_key
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


missing_rows = (
    fact_parent_labour_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} observations missing after MERGE"
    )


print("FACT PARENT LABOUR MERGED")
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
