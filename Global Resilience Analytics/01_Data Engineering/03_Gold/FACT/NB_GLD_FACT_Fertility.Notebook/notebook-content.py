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


SOURCE_TABLE = "dbo_1.silver_worldbank"

ENTITY_DIM = "dbo.dim_entity"
DATE_DIM = "dbo.dim_date"
INDICATOR_DIM = "dbo.dim_indicator"

TARGET_TABLE = "dbo.fact_fertility"


FERTILITY_INDICATORS = {
    "SP.DYN.TFRT.IN":
        "WORLD_BANK::SP.DYN.TFRT.IN"
}


worldbank_df = spark.table(
    SOURCE_TABLE
)


entity_dim_df = (
    spark.table(
        ENTITY_DIM
    )

    .select(
        "entity_key",

        F.upper(
            F.trim(
                F.col("entity_code")
            )
        ).alias("entity_code"),

        "entity_class",
        "is_country_level",
        "is_aggregate",
        "canonical_country_iso3"
    )

    .distinct()
)


date_dim_df = (
    spark.table(
        DATE_DIM
    )

    .select(
        "year_key",

        F.col("year")
        .cast("int")
        .alias("year")
    )

    .distinct()
)


indicator_dim_df = (
    spark.table(
        INDICATOR_DIM
    )

    .filter(
        F.col("indicator_key").isin(
            list(
                FERTILITY_INDICATORS.values()
            )
        )
    )

    .select(
        "indicator_key",
        "indicator_code",
        "unit",

        "research_domain",
        "primary_role",
        "use_as_outcome"
    )

    .distinct()
)


print(f"Source table  : {SOURCE_TABLE}")
print(f"Entity dim    : {ENTITY_DIM}")
print(f"Date dim      : {DATE_DIM}")
print(f"Indicator dim : {INDICATOR_DIM}")
print(f"Target table  : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE CONFIGURATION
# ------------------------------------------------------------

indicator_rows = (
    indicator_dim_df
    .collect()
)


registered_keys = {
    row["indicator_key"]
    for row in indicator_rows
}


expected_keys = set(
    FERTILITY_INDICATORS.values()
)


missing_keys = (
    expected_keys
    - registered_keys
)


invalid_metadata = [
    row["indicator_key"]

    for row in indicator_rows

    if (
        row["research_domain"]
        != "FERTILITY"

        or row["primary_role"]
        != "OUTCOME"

        or not row["use_as_outcome"]
    )
]


dimension_counts = {
    "entities":
        entity_dim_df.count(),

    "years":
        date_dim_df.count(),

    "indicators":
        len(registered_keys)
}


errors = []


if missing_keys:

    errors.append(
        "missing fertility indicators: "
        f"{sorted(missing_keys)}"
    )


if invalid_metadata:

    errors.append(
        "invalid fertility outcome metadata: "
        f"{invalid_metadata}"
    )


if dimension_counts["entities"] == 0:

    errors.append(
        "dim_entity is empty"
    )


if dimension_counts["years"] == 0:

    errors.append(
        "dim_date is empty"
    )


if errors:

    raise ValueError(
        "Fertility configuration failed: "
        + "; ".join(errors)
    )


print(
    f"Validated indicators : "
    f"{dimension_counts['indicators']}"
)

print(
    f"Entity dimension rows: "
    f"{dimension_counts['entities']:,}"
)

print(
    f"Date dimension rows  : "
    f"{dimension_counts['years']:,}"
)


display(
    indicator_dim_df
    .orderBy(
        "indicator_key"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD FERTILITY FACT
# ------------------------------------------------------------

source_df = (
    worldbank_df

    .filter(
        F.col("indicator_code").isin(
            list(
                FERTILITY_INDICATORS.keys()
            )
        )
    )

    .filter(
        F.col("iso3").isNotNull()
        &
        F.col("year").isNotNull()
        &
        F.col("value").isNotNull()
    )

    .select(
        F.upper(
            F.trim(
                F.col("iso3")
            )
        ).alias("entity_code"),

        F.col("year")
        .cast("int")
        .alias("year"),

        F.concat(
            F.lit("WORLD_BANK::"),

            F.upper(
                F.trim(
                    F.col("indicator_code")
                )
            )
        ).alias("indicator_key"),

        F.col("value")
        .cast("double")
        .alias("value"),

        F.col("unit")
        .cast("string")
        .alias("source_unit"),

        F.col("source")
        .cast("string")
        .alias("source_system"),

        F.col("dataset")
        .cast("string")
        .alias("source_dataset"),

        F.col("run_id")
        .cast("string")
        .alias("source_run_id")
    )
)


fact_fertility_df = (
    source_df

    .join(
        F.broadcast(
            entity_dim_df.select(
                "entity_key",
                "entity_code"
            )
        ),
        on="entity_code",
        how="inner"
    )

    .join(
        F.broadcast(
            date_dim_df
        ),
        on="year",
        how="inner"
    )

    .join(
        F.broadcast(
            indicator_dim_df

            .select(
                "indicator_key",

                F.col("unit")
                .alias(
                    "registered_unit"
                )
            )
        ),
        on="indicator_key",
        how="inner"
    )

    .withColumn(
        "fact_key",

        F.concat(
            F.lit("FT_"),

            F.upper(
                F.substring(
                    F.sha2(
                        F.concat_ws(
                            "||",
                            F.col("entity_key"),
                            F.col("year_key")
                            .cast("string"),
                            F.col("indicator_key")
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
    "unit",

    F.coalesce(
        F.when(
            F.length(
                F.trim(
                    F.coalesce(
                        F.col("source_unit"),
                        F.lit("")
                    )
                )
            ) > 0,
            F.trim(
                F.col("source_unit")
            )
        ),

        F.when(
            F.length(
                F.trim(
                    F.coalesce(
                        F.col("registered_unit"),
                        F.lit("")
                    )
                )
            ) > 0,
            F.trim(
                F.col("registered_unit")
            )
        ),

        F.lit("births per woman")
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

        "value",
        "unit",

        "source_system",
        "source_dataset",
        "source_run_id",

        "created_at_utc"
    )
)


source_rows = (
    source_df.count()
)


fact_rows = (
    fact_fertility_df.count()
)


print(
    f"Eligible source rows: "
    f"{source_rows:,}"
)

print(
    f"Fact rows before validation: "
    f"{fact_rows:,}"
)


if source_rows == 0:

    raise ValueError(
        "No World Bank fertility observations found"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE AND PROFILE
# ------------------------------------------------------------

unmatched_entities_df = (
    source_df

    .join(
        entity_dim_df.select(
            "entity_code"
        ),
        on="entity_code",
        how="left_anti"
    )

    .select(
        "entity_code"
    )

    .distinct()
)


unmatched_years_df = (
    source_df

    .join(
        date_dim_df.select(
            "year"
        ),
        on="year",
        how="left_anti"
    )

    .select(
        "year"
    )

    .distinct()
)


unmatched_indicators_df = (
    source_df

    .join(
        indicator_dim_df.select(
            "indicator_key"
        ),
        on="indicator_key",
        how="left_anti"
    )

    .select(
        "indicator_key"
    )

    .distinct()
)


fact_validation_df = (
    fact_fertility_df

    .join(
        F.broadcast(
            entity_dim_df.select(
                "entity_key",
                "entity_class",
                "is_country_level",
                "is_aggregate"
            )
        ),
        on="entity_key",
        how="left"
    )
)


validation = (
    fact_validation_df

    .agg(
        F.count("*")
        .alias("rows"),

        F.countDistinct(
            "fact_key"
        ).alias("unique_keys"),

        F.countDistinct(
            "entity_key"
        ).alias("entities"),

        F.countDistinct(
            F.when(
                F.col("is_country_level"),
                F.col("entity_key")
            )
        ).alias(
            "country_entities"
        ),

        F.countDistinct(
            F.when(
                F.col("is_aggregate"),
                F.col("entity_key")
            )
        ).alias(
            "aggregate_entities"
        ),

        F.countDistinct(
            "year_key"
        ).alias("years"),

        F.min(
            "year_key"
        ).alias("min_year"),

        F.max(
            "year_key"
        ).alias("max_year"),

        F.sum(
            F.when(
                F.col("value") < 0,
                1
            )
            .otherwise(0)
        ).alias(
            "negative_values"
        ),

        F.sum(
            F.when(
                F.col("value") > 15,
                1
            )
            .otherwise(0)
        ).alias(
            "implausible_values"
        ),

        F.sum(
            F.when(
                F.col("unit").isNull()
                |
                (
                    F.trim("unit")
                    == ""
                ),
                1
            )
            .otherwise(0)
        ).alias(
            "null_units"
        )
    )

    .first()
)


duplicate_grain = (
    fact_fertility_df

    .groupBy(
        "entity_key",
        "year_key",
        "indicator_key"
    )

    .count()

    .filter(
        F.col("count") > 1
    )

    .limit(1)

    .count()
)


unmatched_entity_count = (
    unmatched_entities_df.count()
)


unmatched_year_count = (
    unmatched_years_df.count()
)


unmatched_indicator_count = (
    unmatched_indicators_df.count()
)


errors = []


if validation["rows"] == 0:

    errors.append(
        "fact_fertility is empty"
    )


if (
    validation["rows"]
    != validation["unique_keys"]
):

    errors.append(
        "duplicate fact keys"
    )


if duplicate_grain:

    errors.append(
        "duplicate business grain"
    )


if validation["negative_values"]:

    errors.append(
        "negative fertility values"
    )


if validation["implausible_values"]:

    errors.append(
        "fertility values above 15"
    )


if validation["null_units"]:

    errors.append(
        "NULL or blank units"
    )


if unmatched_entity_count:

    errors.append(
        f"{unmatched_entity_count} "
        "unmatched entities"
    )


if unmatched_year_count:

    errors.append(
        f"{unmatched_year_count} "
        "unmatched years"
    )


if unmatched_indicator_count:

    errors.append(
        f"{unmatched_indicator_count} "
        "unmatched indicators"
    )


if unmatched_entity_count:

    print(
        "Unmatched entities:"
    )

    display(
        unmatched_entities_df
        .orderBy(
            "entity_code"
        )
    )


if unmatched_year_count:

    print(
        "Unmatched years:"
    )

    display(
        unmatched_years_df
        .orderBy(
            "year"
        )
    )


if unmatched_indicator_count:

    print(
        "Unmatched indicators:"
    )

    display(
        unmatched_indicators_df
        .orderBy(
            "indicator_key"
        )
    )


if errors:

    raise ValueError(
        "Fertility fact validation failed: "
        + "; ".join(errors)
    )


print(
    f"Rows               : "
    f"{validation['rows']:,}"
)

print(
    f"Entities           : "
    f"{validation['entities']:,}"
)

print(
    f"Country entities   : "
    f"{validation['country_entities']:,}"
)

print(
    f"Aggregate entities : "
    f"{validation['aggregate_entities']:,}"
)

print(
    f"Years              : "
    f"{validation['years']:,}"
)

print(
    f"Coverage           : "
    f"{validation['min_year']}-"
    f"{validation['max_year']}"
)


display(
    fact_validation_df

    .groupBy(
        "year_key"
    )

    .agg(
        F.countDistinct(
            F.when(
                F.col("is_country_level"),
                F.col("entity_key")
            )
        ).alias(
            "country_entities"
        ),

        F.countDistinct(
            F.when(
                F.col("is_aggregate"),
                F.col("entity_key")
            )
        ).alias(
            "aggregate_entities"
        ),

        F.round(
            F.avg(
                F.when(
                    F.col("is_country_level"),
                    F.col("value")
                )
            ),
            3
        ).alias(
            "average_country_fertility"
        ),

        F.round(
            F.min(
                F.when(
                    F.col("is_country_level"),
                    F.col("value")
                )
            ),
            3
        ).alias(
            "minimum_country_fertility"
        ),

        F.round(
            F.max(
                F.when(
                    F.col("is_country_level"),
                    F.col("value")
                )
            ),
            3
        ).alias(
            "maximum_country_fertility"
        )
    )

    .orderBy(
        "year_key"
    )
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


TARGET_TABLE = "dbo.fact_fertility"

MERGE_CONDITION = """
    t.entity_key = s.entity_key
    AND t.year_key = s.year_key
    AND t.indicator_key = s.indicator_key
"""

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_fertility_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_fertility_df.alias("s"),
            MERGE_CONDITION
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source observations exist after MERGE
MERGE_KEYS = ["entity_key", "year_key", "indicator_key"]

missing_rows = (
    fact_fertility_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} fertility observations missing after MERGE"
    )

saved_rows = spark.table(TARGET_TABLE).count()

print("FACT FERTILITY MERGED")
print(f"Target             : {TARGET_TABLE}")
print(f"Rows               : {saved_rows:,}")
print(f"Entities           : {validation['entities']:,}")
print(f"Country entities   : {validation['country_entities']:,}")
print(f"Aggregate entities : {validation['aggregate_entities']:,}")
print(
    f"Coverage           : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
