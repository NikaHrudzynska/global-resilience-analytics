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


SOURCE_TABLE = "dbo_1.silver_who"
TARGET_TABLE = "dbo.fact_health"

ENTITY_DIM = "dbo.dim_entity"
DATE_DIM = "dbo.dim_date"
INDICATOR_DIM = "dbo.dim_indicator"
POPULATION_DIM = "dbo.dim_population_group"


who_df = spark.table(SOURCE_TABLE)

entity_dim_df = (
    spark.table(ENTITY_DIM)
    .select(
        "entity_key",
        F.upper(F.trim("entity_code"))
            .alias("entity_code"),
        "is_country_level",
        "is_aggregate"
    )
    .distinct()
)

date_dim_df = (
    spark.table(DATE_DIM)
    .select(
        "year_key",
        F.col("year").cast("int").alias("year")
    )
    .distinct()
)

indicator_dim_df = (
    spark.table(INDICATOR_DIM)
    .filter(F.col("source_system") == "WHO")
    .select(
        "indicator_key",
        "indicator_code",
        "unit"
    )
    .distinct()
)

population_dim_df = (
    spark.table(POPULATION_DIM)
    .select(
        "population_group_key",
        "sex",
        "age_group",
        "wealth_quintile",
        "household_type",
        "children_category",
        "population_type"
    )
    .distinct()
)

# Validate source schema and configuration
required_columns = {
    "iso3",
    "year",
    "indicator_code",
    "sex",
    "age_group",
    "wealth_quintile",
    "value",
    "lower_bound",
    "upper_bound",
    "unit",
    "source",
    "dataset",
    "run_id"
}


missing_columns = (
    required_columns
    - set(who_df.columns)
)


who_indicator_count = (
    indicator_dim_df.count()
)


if missing_columns:

    raise ValueError(
        "Missing WHO columns: "
        f"{sorted(missing_columns)}"
    )


if who_indicator_count == 0:

    raise ValueError(
        "No WHO indicators found "
        "in dim_indicator"
    )


print(f"WHO indicators : "
    f"{who_indicator_count}")

print(f"Source table   : {SOURCE_TABLE}")
print(f"Entity dim     : {ENTITY_DIM}")
print(f"Date dim       : {DATE_DIM}")
print(f"Indicator dim  : {INDICATOR_DIM}")
print(f"Population dim : {POPULATION_DIM}")
print(f"Target table   : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD HEALTH FACT
# ------------------------------------------------------------

def normalize_group(column_name):

    return F.upper(
        F.regexp_replace(
            F.trim(
                F.coalesce(
                    F.col(column_name).cast("string"),
                    F.lit("TOTAL")
                )
            ),
            r"[^A-Za-z0-9]+",
            "_"
        )
    )


def nonblank(column_name):

    value = F.trim(
        F.col(column_name).cast("string")
    )

    return F.when(
        F.length(value) > 0,
        value
    )


source_df = (
    who_df

    .filter(
        F.col("iso3").isNotNull()
        & F.col("year").isNotNull()
        & F.col("indicator_code").isNotNull()
        & F.col("value").isNotNull()
    )

    .select(
        F.upper(F.trim("iso3"))
            .alias("entity_code"),

        F.col("year").cast("int")
            .alias("year"),

        F.concat(
            F.lit("WHO::"),
            F.upper(F.trim("indicator_code"))
        ).alias("indicator_key"),

        normalize_group("sex")
            .alias("sex"),

        normalize_group("age_group")
            .alias("age_group"),

        normalize_group("wealth_quintile")
            .alias("wealth_quintile"),

        F.lit("TOTAL")
            .alias("household_type"),

        F.lit("TOTAL")
            .alias("children_category"),

        F.lit("GENERAL_POPULATION")
            .alias("population_type"),

        F.col("value").cast("double")
            .alias("value"),

        F.col("lower_bound").cast("double")
            .alias("lower_bound"),

        F.col("upper_bound").cast("double")
            .alias("upper_bound"),

        F.col("unit").cast("string")
            .alias("source_unit"),

        F.col("source").cast("string")
            .alias("source_system"),

        F.col("dataset").cast("string")
            .alias("source_dataset"),

        F.col("run_id").cast("string")
            .alias("source_run_id")
    )
)


fact_health_df = (
    source_df

    .join(
        F.broadcast(
            entity_dim_df.select(
                "entity_key",
                "entity_code"
            )
        ),
        "entity_code"
    )

    .join(
        F.broadcast(date_dim_df),
        "year"
    )

    .join(
        F.broadcast(
            indicator_dim_df.select(
                "indicator_key",
                F.col("unit").alias("registered_unit")
            )
        ),
        "indicator_key"
    )

    .join(
        F.broadcast(population_dim_df),
        [
            "sex",
            "age_group",
            "wealth_quintile",
            "household_type",
            "children_category",
            "population_type"
        ]
    )

    .withColumn(
        "unit",
        F.coalesce(
            nonblank("source_unit"),
            nonblank("registered_unit")
        )
    )

    .withColumn(
        "fact_key",
        F.concat(
            F.lit("FH_"),
            F.upper(
                F.substring(
                    F.sha2(
                        F.concat_ws(
                            "||",
                            "entity_key",
                            F.col("year_key").cast("string"),
                            "indicator_key",
                            "population_group_key"
                        ),
                        256
                    ),
                    1,
                    20
                )
            )
        )
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
    )

    .select(
        "fact_key",
        "entity_key",
        "year_key",
        "indicator_key",
        "population_group_key",
        "value",
        "lower_bound",
        "upper_bound",
        "unit",
        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)


source_rows = source_df.count()
fact_rows = fact_health_df.count()


print(
    f"Eligible source rows       : "
    f"{source_rows:,}"
)

print(
    f"Fact rows before validation: "
    f"{fact_rows:,}"
)


display(
    fact_health_df
    .groupBy("indicator_key", "unit")
    .agg(
        F.count("*").alias("observations"),
        F.countDistinct("entity_key")
            .alias("entities"),
        F.countDistinct("population_group_key")
            .alias("groups"),
        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year")
    )
    .orderBy("indicator_key")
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

fact_check_df = (
    fact_health_df

    .join(
        F.broadcast(
            entity_dim_df.select(
                "entity_key",
                "is_country_level",
                "is_aggregate"
            )
        ),
        "entity_key"
    )
)


validation = (
    fact_check_df

    .agg(
        F.count("*").alias("rows"),

        F.countDistinct(
            F.struct(
                "entity_key",
                "year_key",
                "indicator_key",
                "population_group_key"
            )
        ).alias("grain"),

        F.countDistinct("entity_key")
            .alias("entities"),

        F.countDistinct(
            F.when(
                F.col("is_country_level"),
                F.col("entity_key")
            )
        ).alias("country_entities"),

        F.countDistinct(
            F.when(
                F.col("is_aggregate"),
                F.col("entity_key")
            )
        ).alias("aggregate_entities"),

        F.countDistinct("indicator_key")
            .alias("indicators"),

        F.countDistinct("population_group_key")
            .alias("population_groups"),

        F.countDistinct("year_key")
            .alias("years"),

        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),

        F.sum(
            F.when(
                F.col("unit").isNull()
                | (F.trim("unit") == ""),
                1
            ).otherwise(0)
        ).alias("blank_units"),

        F.sum(
            F.when(
                F.col("lower_bound").isNotNull()
                & F.col("upper_bound").isNotNull()
                & (
                    F.col("lower_bound")
                    > F.col("upper_bound")
                ),
                1
            ).otherwise(0)
        ).alias("invalid_bounds")
    )

    .first()
)


checks = {
    "empty fact":
        validation["rows"] == 0,

    "dimension join row loss":
        validation["rows"] != source_rows,

    "duplicate business grain":
        validation["rows"] != validation["grain"],

    "missing WHO indicators":
        validation["indicators"]
        != who_indicator_count,

    "blank units":
        validation["blank_units"] > 0,

    "invalid confidence bounds":
        validation["invalid_bounds"] > 0
}


errors = [
    name
    for name, failed in checks.items()
    if failed
]


if errors:

    raise ValueError(
        "Health validation failed: "
        + "; ".join(errors)
    )


print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Countries: {validation['country_entities']:,} | "
    f"Aggregates: {validation['aggregate_entities']:,}"
)

print(
    f"Indicators: {validation['indicators']} | "
    f"Groups: {validation['population_groups']:,} | "
    f"Years: {validation['years']} | "
    f"Coverage: {validation['min_year']}-"
    f"{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.table(
        "dbo.dim_country"
    )
    .filter(
        F.col("iso3").isin(
            "AIA",
            "COK",
            "MSR",
            "NIU",
            "XKX"
        )
    )
    .select(
        "iso3",
        "iso2",
        "m49_code",
        "country_name",
        "country_source",
        "is_project_extension",
        "is_who_extension",
        "is_world_bank_extension"
    )
    .orderBy("iso3")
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


TARGET_TABLE = "dbo.fact_health"

MERGE_KEYS = [
    "entity_key",
    "year_key",
    "indicator_key",
    "population_group_key"
]

condition = " AND ".join(
    f"t.{key} = s.{key}" for key in MERGE_KEYS
)

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_health_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_health_df.alias("s"),
            condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source observations exist
missing_rows = (
    fact_health_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} health observations missing after MERGE"
    )

saved_rows = spark.table(TARGET_TABLE).count()

print("FACT HEALTH MERGED")
print(f"Target            : {TARGET_TABLE}")
print(f"Rows              : {saved_rows:,}")
print(f"Entities          : {validation['entities']:,}")
print(f"Indicators        : {validation['indicators']:,}")
print(f"Population groups : {validation['population_groups']:,}")
print(
    f"Coverage          : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
