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

TARGET_TABLE = "dbo.fact_socioeconomic_context"


CONTEXT_INDICATORS = {
    "NY.GDP.PCAP.CD":
        "WORLD_BANK::NY.GDP.PCAP.CD",

    "FP.CPI.TOTL.ZG":
        "WORLD_BANK::FP.CPI.TOTL.ZG",

    "SL.UEM.TOTL.ZS":
        "WORLD_BANK::SL.UEM.TOTL.ZS",

    "SP.POP.TOTL":
        "WORLD_BANK::SP.POP.TOTL",

    "SP.URB.TOTL.IN.ZS":
        "WORLD_BANK::SP.URB.TOTL.IN.ZS",

    "SH.XPD.CHEX.GD.ZS":
        "WORLD_BANK::SH.XPD.CHEX.GD.ZS",

    "MS.MIL.XPND.CD":
        "WORLD_BANK::MS.MIL.XPND.CD"
}


# Controlled fallback only when both source and
# dim_indicator units are blank.
UNIT_FALLBACKS = {
    "NY.GDP.PCAP.CD": "current US$",
    "FP.CPI.TOTL.ZG": "annual %",
    "SL.UEM.TOTL.ZS": "% of total labor force",
    "SP.POP.TOTL": "persons",
    "SP.URB.TOTL.IN.ZS": "% of total population",
    "SH.XPD.CHEX.GD.ZS": "% of GDP",
    "MS.MIL.XPND.CD": "current US$"
}


worldbank_df = spark.table(
    SOURCE_TABLE
)


entity_dim_df = (
    spark.table(ENTITY_DIM)

    .select(
        "entity_key",

        F.upper(
            F.trim("entity_code")
        ).alias("entity_code"),

        "entity_class",
        "is_country_level",
        "is_aggregate"
    )

    .distinct()
)


date_dim_df = (
    spark.table(DATE_DIM)

    .select(
        "year_key",

        F.col("year")
        .cast("int")
        .alias("year")
    )

    .distinct()
)


indicator_dim_df = (
    spark.table(INDICATOR_DIM)

    .filter(
        F.col("indicator_key").isin(
            list(
                CONTEXT_INDICATORS.values()
            )
        )
    )

    .select(
        "indicator_key",
        "indicator_code",
        "indicator_name",
        "unit",

        "research_domain",
        "primary_role",

        "use_as_predictor",
        "use_as_control"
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
    indicator_dim_df.collect()
)


registered_keys = {
    row["indicator_key"]
    for row in indicator_rows
}


expected_keys = set(
    CONTEXT_INDICATORS.values()
)


missing_keys = (
    expected_keys
    - registered_keys
)


invalid_indicators = [
    row["indicator_key"]

    for row in indicator_rows

    if (
        not row["use_as_predictor"]
        and not row["use_as_control"]
    )
]


errors = []


if missing_keys:

    errors.append(
        "missing indicators: "
        f"{sorted(missing_keys)}"
    )


if invalid_indicators:

    errors.append(
        "indicators not enabled as predictors "
        "or controls: "
        f"{invalid_indicators}"
    )


if entity_dim_df.limit(1).count() == 0:

    errors.append(
        "dim_entity is empty"
    )


if date_dim_df.limit(1).count() == 0:

    errors.append(
        "dim_date is empty"
    )


if errors:

    raise ValueError(
        "Country-context configuration failed: "
        + "; ".join(errors)
    )


print(
    f"Validated indicators: "
    f"{len(registered_keys)}"
)


display(
    indicator_dim_df

    .select(
        "indicator_key",
        "indicator_name",
        "unit",
        "research_domain",
        "primary_role",
        "use_as_predictor",
        "use_as_control"
    )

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
# Standardize selected World Bank observations
# ------------------------------------------------------------

indicator_codes = list(
    CONTEXT_INDICATORS.keys()
)


unit_fallback_map = F.create_map(
    [
        item

        for code, unit
        in UNIT_FALLBACKS.items()

        for item in (
            F.lit(code),
            F.lit(unit)
        )
    ]
)


def nonblank(column_name):

    value = F.trim(
        F.col(column_name)
        .cast("string")
    )

    return F.when(
        F.length(value) > 0,
        value
    )



source_df = (
    worldbank_df

    .withColumn(
        "indicator_code",

        F.upper(
            F.trim(
                F.col("indicator_code")
                .cast("string")
            )
        )
    )

    .filter(
        F.col("indicator_code").isin(
            indicator_codes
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
                .cast("string")
            )
        ).alias("entity_code"),

        F.col("year")
        .cast("int")
        .alias("year"),

        "indicator_code",

        F.concat(
            F.lit("WORLD_BANK::"),
            F.col("indicator_code")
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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# Join Gold dimensions and build the fact.
# ------------------------------------------------------------
 
fact_country_context_df = (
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
            date_dim_df.select(
                "year_key",
                "year"
            )
        ),
        on="year",
        how="inner"
    )

    .join(
        F.broadcast(
            indicator_dim_df.select(
                "indicator_key",

                F.col("unit")
                .cast("string")
                .alias("registered_unit")
            )
        ),
        on="indicator_key",
        how="inner"
    )

    .withColumn(
        "unit",

        F.coalesce(
            nonblank("source_unit"),
            nonblank("registered_unit"),

            F.element_at(
                unit_fallback_map,
                F.col("indicator_code")
            )
        )
    )

    .withColumn(
        "fact_key",

        F.concat(
            F.lit("FC_"),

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


source_rows = source_df.count()
fact_rows = fact_country_context_df.count()


if source_rows == 0:

    raise ValueError(
        "No configured World Bank context "
        "observations were found"
    )


print(
    f"Eligible source rows       : "
    f"{source_rows:,}"
)

print(
    f"Fact rows before validation: "
    f"{fact_rows:,}"
)


display(
    fact_country_context_df

    .groupBy(
        "indicator_key",
        "unit"
    )

    .agg(
        F.count("*")
        .alias("observations"),

        F.countDistinct(
            "entity_key"
        ).alias("entities"),

        F.min("year_key")
        .alias("min_year"),

        F.max("year_key")
        .alias("max_year")
    )

    .orderBy(
        "indicator_key",
        "unit"
    )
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
    fact_country_context_df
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
    .join(
        F.broadcast(
            indicator_dim_df.select(
                "indicator_key",
                "indicator_code"
            )
        ),
        "indicator_key"
    )
)


invalid_value = (
    (
        F.col("indicator_code").isin(
            "NY.GDP.PCAP.CD",
            "SP.POP.TOTL",
            "MS.MIL.XPND.CD"
        )
        &
        (F.col("value") < 0)
    )
    |
    (
        F.col("indicator_code").isin(
            "SL.UEM.TOTL.ZS",
            "SP.URB.TOTL.IN.ZS",
            "SH.XPD.CHEX.GD.ZS"
        )
        &
        ~F.col("value").between(0, 100)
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
                "indicator_key"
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
                invalid_value,
                1
            ).otherwise(0)
        ).alias("invalid_values")
    )
    .first()
)


checks = {
    "empty fact":
        validation["rows"] == 0,

    "row loss after joins":
        validation["rows"] != source_rows,

    "duplicate business grain":
        validation["rows"] != validation["grain"],

    "missing indicators":
        validation["indicators"]
        != len(CONTEXT_INDICATORS),

    "blank units":
        validation["blank_units"] > 0,

    "implausible values":
        validation["invalid_values"] > 0
}


errors = [
    name
    for name, failed in checks.items()
    if failed
]


if errors:
    raise ValueError(
        "Country-context validation failed: "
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

# ------------------------------------------------------------
# MERGE AND SUMMARIZE
# ------------------------------------------------------------


TARGET_TABLE = "dbo.fact_socioeconomic_context"

MERGE_KEYS = ["entity_key", "year_key", "indicator_key"]

condition = " AND ".join(
    f"t.{key} = s.{key}" for key in MERGE_KEYS
)

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_country_context_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(fact_country_context_df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source observations exist
missing_rows = (
    fact_country_context_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} context observations missing after MERGE"
    )

saved_rows = spark.table(TARGET_TABLE).count()

print("FACT COUNTRY SocioEconomic CONTEXT MERGED")
print(f"Target             : {TARGET_TABLE}")
print(f"Rows               : {saved_rows:,}")
print(f"Entities           : {validation['entities']:,}")
print(f"Country entities   : {validation['country_entities']:,}")
print(f"Aggregate entities : {validation['aggregate_entities']:,}")
print(f"Indicators         : {validation['indicators']:,}")
print(
    f"Coverage           : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
