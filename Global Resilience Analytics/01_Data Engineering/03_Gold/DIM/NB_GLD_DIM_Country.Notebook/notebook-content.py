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
# IMPORTS 
# ------------------------------------------------------------

from pyspark.sql import functions as F
from pyspark.sql import Window
from delta.tables import DeltaTable


TARGET_TABLE = "dim_country"

print(
    f"Target table: {TARGET_TABLE}"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# READ SOURCE DATA
# ------------------------------------------------------------

country_ref_df = spark.table(
    "dbo_1.ref_country"
)


print(
    f"Input rows: "
    f"{country_ref_df.count()}"
)

display(
    country_ref_df.limit(20)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DATA QUALITY CHECKS
# ------------------------------------------------------------

print(
    "Rows with NULL ISO3:"
)

display(
    country_ref_df
    .filter(
        F.col("iso3").isNull()
    )
)


print(
    "Duplicate ISO3 values:"
)

display(
    country_ref_df

    .groupBy("iso3")

    .count()

    .filter(
        F.col("count") > 1
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD BASE COUNTRY REGISTER
# ------------------------------------------------------------

base_country_df = (
    country_ref_df

    .filter(
        F.col("iso3").isNotNull()
    )

    .select(
        F.upper(
            F.trim(
                F.col("iso3")
            )
        ).alias("iso3"),

        F.upper(
            F.trim(
                F.col("iso2")
            )
        ).alias("iso2"),

        F.lpad(
            F.regexp_replace(
                F.col("m49_code")
                .cast("string"),
                r"[^0-9]",
                ""
            ),
            3,
            "0"
        ).alias("m49_code"),

        F.trim(
            F.col("country_name_un")
        ).alias("country_name"),

        F.lit("UN_REFERENCE")
        .alias("country_source")
    )

    .dropDuplicates([
        "iso3"
    ])
)


print(
    f"Base countries: "
    f"{base_country_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD PROJECT COUNTRY EXTENSIONS
# ------------------------------------------------------------

# Channel Islands is a territorial aggregate,
# not a separate country-level analytical unit.

COUNTRY_EXCLUSIONS = [
    "CHI"
]


# World Bank country-level extensions
worldbank_extensions_df = (
    spark.table(
        "dbo_1.silver_worldbank"
    )

    .filter(
        F.upper(
            F.trim("entity_type")
        ) == "COUNTRY"
    )

    .select(
        F.upper(
            F.trim("iso3")
        ).alias("iso3"),

        F.upper(
            F.trim("iso2")
        ).alias("iso2"),

        F.lit(None)
            .cast("string")
            .alias("m49_code"),

        F.trim("country_name")
            .alias("country_name"),

        F.lit("WORLD_BANK_EXTENSION")
            .alias("country_source")
    )
)


# WHO country and territory extensions
who_extensions_df = (
    spark.table(
        "dbo_1.silver_who"
    )

    .filter(
        F.upper(
            F.trim("entity_type")
        ).isin(
            "COUNTRY",
            "TERRITORY"
        )
    )

    .select(
        F.upper(
            F.trim("iso3")
        ).alias("iso3"),

        F.upper(
            F.trim("iso2")
        ).alias("iso2"),

        F.lpad(
            F.regexp_replace(
                F.col("m49_code")
                    .cast("string"),
                r"[^0-9]",
                ""
            ),
            3,
            "0"
        ).alias("m49_code"),

        F.trim("country_name")
            .alias("country_name"),

        F.lit("WHO_EXTENSION")
            .alias("country_source")
    )
)


candidate_extensions_df = (
    worldbank_extensions_df

    .unionByName(
        who_extensions_df
    )

    .filter(
        F.col("iso3").isNotNull()
        &
        ~F.col("iso3").isin(
            COUNTRY_EXCLUSIONS
        )
    )

    # Prefer a populated M49 code where available
    .groupBy("iso3")

    .agg(
        F.first(
            "iso2",
            ignorenulls=True
        ).alias("iso2"),

        F.first(
            "m49_code",
            ignorenulls=True
        ).alias("m49_code"),

        F.first(
            "country_name",
            ignorenulls=True
        ).alias("country_name"),

        F.concat_ws(
            ",",
            F.array_sort(
                F.collect_set(
                    "country_source"
                )
            )
        ).alias("country_source")
    )
)


missing_country_extensions_df = (
    candidate_extensions_df

    .join(
        base_country_df.select("iso3"),
        "iso3",
        "left_anti"
    )
)


print(
    "Country and territory extensions:"
)

display(
    missing_country_extensions_df
    .orderBy("iso3")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD FINAL COUNTRY DIMENSION
# ------------------------------------------------------------

dim_country_df = (
    base_country_df

    .unionByName(
        missing_country_extensions_df
    )

    .dropDuplicates([
        "iso3"
    ])

    .withColumn(
        "is_un_reference_country",
        F.col("country_source")
        == "UN_REFERENCE"
    )

    .withColumn(
        "is_project_extension",
        F.col("country_source")
        != "UN_REFERENCE"
    )

    .withColumn(
        "is_world_bank_extension",
        F.col("country_source")
        .contains("WORLD_BANK_EXTENSION")
    )

    .withColumn(
        "is_who_extension",
        F.col("country_source")
        .contains("WHO_EXTENSION")
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
    )

    .select(
        "iso3",
        "iso2",
        "m49_code",
        "country_name",

        "country_source",
        "is_un_reference_country",
        "is_project_extension",
        "is_world_bank_extension",
        "is_who_extension",

        "created_at_utc"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE COUNTRY DIMENSION
# ------------------------------------------------------------

validation = (
    dim_country_df

    .agg(
        F.count("*")
        .alias("rows"),

        F.countDistinct("iso3")
        .alias("unique_iso3"),

        F.sum(
            F.when(
                F.col("iso3").isNull()
                |
                (F.trim("iso3") == ""),
                1
            ).otherwise(0)
        ).alias("null_iso3"),

        F.sum(
            F.when(
                F.col("country_name").isNull()
                |
                (F.trim("country_name") == ""),
                1
            ).otherwise(0)
        ).alias("null_names"),

        F.sum(
            F.col("is_project_extension")
            .cast("int")
        ).alias("project_extensions")
    )

    .first()
)


if validation["rows"] != validation["unique_iso3"]:
    raise ValueError(
        "Duplicate ISO3 values in dim_country"
    )

if validation["null_iso3"]:
    raise ValueError(
        "NULL ISO3 values in dim_country"
    )

if validation["null_names"]:
    raise ValueError(
        "NULL names in dim_country"
    )


kosovo_count = (
    dim_country_df

    .filter(
        F.col("iso3") == "XKX"
    )

    .count()
)


channel_islands_count = (
    dim_country_df

    .filter(
        F.col("iso3") == "CHI"
    )

    .count()
)


if kosovo_count != 1:

    raise ValueError(
        "Kosovo XKX must exist exactly once "
        "in dim_country"
    )


if channel_islands_count != 0:

    raise ValueError(
        "Channel Islands CHI must not be "
        "stored in dim_country"
    )


print(f"Countries         : {validation['rows']:,}")
print(
    f"Project extensions: "
    f"{validation['project_extensions']:,}"
)


display(
    dim_country_df

    .filter(
        F.col("is_project_extension")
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

from delta.tables import DeltaTable

TARGET_TABLE = "dbo.dim_country"

if not spark.catalog.tableExists(TARGET_TABLE):
    dim_country_df.write.format("delta").saveAsTable(TARGET_TABLE)
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_country_df.alias("s"),
            "t.iso3 = s.iso3"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source countries exist after MERGE
missing_rows = (
    dim_country_df.select("iso3")
    .join(
        spark.table(TARGET_TABLE).select("iso3"),
        "iso3",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} countries missing after MERGE")

saved_rows = spark.table(TARGET_TABLE).count()

print("DIM COUNTRY MERGED")
print(f"Target             : {TARGET_TABLE}")
print(f"Countries          : {saved_rows:,}")
print(f"Project extensions : {validation['project_extensions']:,}")
print("Kosovo code        : XKX")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
