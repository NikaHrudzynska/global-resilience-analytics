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
# IMPORTS AND SETTINGS
# ------------------------------------------------------------

from pyspark.sql import functions as F
from delta.tables import DeltaTable


SOURCE_TABLE = "dbo_1.silver_worldbank"
COUNTRY_DIM = "dbo.dim_country"
TARGET_TABLE = "dbo.dim_entity"


# Source labels that must never be treated as
# individual country-level analytical units.
COUNTRY_LEVEL_EXCLUSIONS = {
    "CHI": "Channel Islands territorial aggregate"
}


INCOME_GROUP_CODES = [
    "HIC",
    "LIC",
    "LMC",
    "UMC",
    "MIC",
    "LMY"
]


ECONOMIC_GROUP_CODES = [
    "EUU",
    "EMU",
    "OED"
]


print(f"Source table : {SOURCE_TABLE}")
print(f"Country dim  : {COUNTRY_DIM}")
print(f"Target table : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# READ AND VALIDATE SOURCES
# ------------------------------------------------------------

worldbank_df = spark.table(
    SOURCE_TABLE
)


country_dim_df = (
    spark.table(COUNTRY_DIM)

    .select(
        F.upper(
            F.trim(
                F.col("iso3")
            )
        ).alias("country_iso3"),

        F.col("country_name")
        .alias("dim_country_name")
    )

    .distinct()
)


required_columns = {
    "iso3",
    "iso2",
    "country_name",
    "entity_type",
    "region_code",
    "region",
    "income_level_code",
    "income_level",
    "lending_type_code",
    "lending_type",
    "capital_city",
    "longitude",
    "latitude"
}


missing_columns = (
    required_columns
    - set(worldbank_df.columns)
)


if missing_columns:

    raise ValueError(
        "silver_worldbank is missing required columns: "
        f"{sorted(missing_columns)}"
    )


country_dimension_rows = (
    country_dim_df.count()
)


if country_dimension_rows == 0:

    raise ValueError(
        "dim_country is empty"
    )


print(
    f"World Bank observations: "
    f"{worldbank_df.count():,}"
)

print(
    f"Country dimension rows : "
    f"{country_dimension_rows:,}"
)


display(
    worldbank_df

    .select(
        F.upper(
            F.trim("entity_type")
        ).alias("entity_type")
    )

    .distinct()

    .orderBy("entity_type")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD UNIQUE ENTITY REGISTER
# ------------------------------------------------------------

prepared_entities_df = (
    worldbank_df

    .filter(
        F.col("iso3").isNotNull()
    )

    .select(
        F.upper(
            F.trim("iso3")
        ).alias("entity_code"),

        F.upper(
            F.trim("iso2")
        ).alias("iso2"),

        F.trim(
            F.col("country_name")
        ).alias("entity_name"),

        F.upper(
            F.trim(
                F.coalesce(
                    F.col("entity_type"),
                    F.lit("UNKNOWN")
                )
            )
        ).alias("entity_type_raw"),

        F.col("region_code"),
        F.col("region"),

        F.col("income_level_code"),
        F.col("income_level"),

        F.col("lending_type_code"),
        F.col("lending_type"),

        F.col("capital_city"),

        F.col("longitude")
        .cast("double")
        .alias("longitude"),

        F.col("latitude")
        .cast("double")
        .alias("latitude")
    )
)


# A code should not represent several names or raw types.
source_conflicts_df = (
    prepared_entities_df

    .groupBy("entity_code")

    .agg(
        F.countDistinct(
            "entity_name"
        ).alias("entity_names"),

        F.countDistinct(
            "entity_type_raw"
        ).alias("entity_types")
    )

    .filter(
        (F.col("entity_names") > 1)
        |
        (F.col("entity_types") > 1)
    )
)


if source_conflicts_df.limit(1).count():

    print(
        "Conflicting World Bank entity definitions:"
    )

    display(
        source_conflicts_df
        .orderBy("entity_code")
    )

    raise ValueError(
        "World Bank entity codes have conflicting "
        "names or entity types"
    )


entity_source_df = (
    prepared_entities_df

    .groupBy("entity_code")

    .agg(
        F.first(
            "iso2",
            ignorenulls=True
        ).alias("iso2"),

        F.first(
            "entity_name",
            ignorenulls=True
        ).alias("entity_name"),

        F.first(
            "entity_type_raw",
            ignorenulls=True
        ).alias("entity_type_raw"),

        F.first(
            "region_code",
            ignorenulls=True
        ).alias("region_code"),

        F.first(
            "region",
            ignorenulls=True
        ).alias("region"),

        F.first(
            "income_level_code",
            ignorenulls=True
        ).alias("income_level_code"),

        F.first(
            "income_level",
            ignorenulls=True
        ).alias("income_level"),

        F.first(
            "lending_type_code",
            ignorenulls=True
        ).alias("lending_type_code"),

        F.first(
            "lending_type",
            ignorenulls=True
        ).alias("lending_type"),

        F.first(
            "capital_city",
            ignorenulls=True
        ).alias("capital_city"),

        F.first(
            "longitude",
            ignorenulls=True
        ).alias("longitude"),

        F.first(
            "latitude",
            ignorenulls=True
        ).alias("latitude")
    )
)


print(
    f"Unique World Bank entities: "
    f"{entity_source_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD UNICEF REGIONAL ENTITIES
# ------------------------------------------------------------

unicef_regions_df = (
    spark.table("dbo_1.silver_unicef_child_social_protection")
    .filter(
        F.col("iso3").startswith("AU_")
        | F.col("iso3").startswith("AUREC_")
    )
    .select(
        F.upper(F.trim("iso3")).alias("entity_code")
    )
    .distinct()
    .withColumn("entity_name", F.col("entity_code"))
    .withColumn("entity_type_raw", F.lit("AGGREGATE"))
)

for name, dtype in [
    ("iso2", "string"),
    ("region_code", "string"),
    ("region", "string"),
    ("income_level_code", "string"),
    ("income_level", "string"),
    ("lending_type_code", "string"),
    ("lending_type", "string"),
    ("capital_city", "string"),
    ("longitude", "double"),
    ("latitude", "double")
]:
    unicef_regions_df = unicef_regions_df.withColumn(
        name, F.lit(None).cast(dtype)
    )

unicef_regions_df = unicef_regions_df.join(
    entity_source_df.select("entity_code"),
    "entity_code",
    "left_anti"
)

entity_source_df = entity_source_df.unionByName(unicef_regions_df)

print(f"UNICEF regional entities added: {unicef_regions_df.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD COUNTRY ENTITIES MISSING FROM WORLD BANK
# ------------------------------------------------------------

country_entity_extensions_df = (
    spark.table(
        "dbo.dim_country"
    )

    .select(
        F.upper(
            F.trim("iso3")
        ).alias("entity_code"),

        F.upper(
            F.trim("iso2")
        ).alias("iso2"),

        F.trim("country_name")
            .alias("entity_name"),

        F.lit("COUNTRY_OR_TERRITORY")
            .alias("entity_type_raw"),

        F.lit(None).cast("string")
            .alias("region_code"),

        F.lit(None).cast("string")
            .alias("region"),

        F.lit(None).cast("string")
            .alias("income_level_code"),

        F.lit(None).cast("string")
            .alias("income_level"),

        F.lit(None).cast("string")
            .alias("lending_type_code"),

        F.lit(None).cast("string")
            .alias("lending_type"),

        F.lit(None).cast("string")
            .alias("capital_city"),

        F.lit(None).cast("double")
            .alias("longitude"),

        F.lit(None).cast("double")
            .alias("latitude")
    )

    .join(
        entity_source_df.select(
            "entity_code"
        ),
        "entity_code",
        "left_anti"
    )
)


entity_source_df = (
    entity_source_df

    .unionByName(
        country_entity_extensions_df
    )

    .dropDuplicates([
        "entity_code"
    ])
)


print(
    f"Entities after country extensions: "
    f"{entity_source_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD UCDP HISTORICAL ENTITIES
# ------------------------------------------------------------

ucdp_historical_df = (
    spark.table(
        "dbo_1.ref_ucdp_country"
    )

    .filter(
        F.col("mapping_status")
        == "MAPPED_HISTORICAL"
    )

    .select(
        F.col("canonical_entity_code")
            .alias("entity_code"),

        F.lit(None).cast("string")
            .alias("iso2"),

        F.col("country_name")
            .alias("entity_name"),

        F.lit("HISTORICAL_COUNTRY")
            .alias("entity_type_raw"),

        F.lit(None).cast("string")
            .alias("region_code"),

        F.lit(None).cast("string")
            .alias("region"),

        F.lit(None).cast("string")
            .alias("income_level_code"),

        F.lit(None).cast("string")
            .alias("income_level"),

        F.lit(None).cast("string")
            .alias("lending_type_code"),

        F.lit(None).cast("string")
            .alias("lending_type"),

        F.lit(None).cast("string")
            .alias("capital_city"),

        F.lit(None).cast("double")
            .alias("longitude"),

        F.lit(None).cast("double")
            .alias("latitude")
    )

    .distinct()
)


entity_source_df = (
    entity_source_df

    .unionByName(
        ucdp_historical_df
    )

    .dropDuplicates([
        "entity_code"
    ])
)


print(
    "Historical UCDP entities added: "
    f"{ucdp_historical_df.count():,}"
)

print(
    "Total entities after UCDP extension: "
    f"{entity_source_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD IDMC ENTITIES
# ------------------------------------------------------------

idmc_df = (
    spark.table("dbo_1.silver_idmc_displacement")
    .filter(F.col("iso3").isin("AB9", "TWN"))
    .select(
        F.upper(F.trim("iso3")).alias("entity_code"),
        F.col("country_name").alias("entity_name")
    )
    .distinct()
)

idmc_df = (
    idmc_df
    .withColumn("entity_type_raw", F.lit("COUNTRY_OR_TERRITORY"))
)

for col_name, dtype in [
    ("iso2", "string"),
    ("region_code", "string"),
    ("region", "string"),
    ("income_level_code", "string"),
    ("income_level", "string"),
    ("lending_type_code", "string"),
    ("lending_type", "string"),
    ("capital_city", "string"),
    ("longitude", "double"),
    ("latitude", "double")
]:
    idmc_df = idmc_df.withColumn(
        col_name, F.lit(None).cast(dtype)
    )

idmc_df = idmc_df.join(
    entity_source_df.select("entity_code"),
    "entity_code",
    "left_anti"
)

entity_source_df = entity_source_df.unionByName(idmc_df)

print(f"IDMC entities added: {idmc_df.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CLASSIFY AND LINK ENTITIES
# ------------------------------------------------------------

excluded_codes = list(
    COUNTRY_LEVEL_EXCLUSIONS.keys()
)


entity_linked_df = (
    entity_source_df

    .join(
        F.broadcast(
            country_dim_df
        ),
        entity_source_df.entity_code
        ==
        country_dim_df.country_iso3,
        how="left"
    )

    .withColumn(
        "country_dimension_match",

        F.col("country_iso3")
        .isNotNull()
    )

    .withColumn(
        "is_country_level",
        (
            F.col("country_iso3").isNotNull()
            |
            (F.col("entity_type_raw") == "HISTORICAL_COUNTRY")
            |
            (F.col("entity_code") == "TWN")
        )
        &
        ~F.col("entity_code").isin(excluded_codes)
    )

    .withColumn(
        "is_aggregate",
        (F.col("entity_type_raw") == "AGGREGATE")
        |
        F.col("entity_code").isin(excluded_codes)
    )

    .withColumn(
        "canonical_country_iso3",

        F.when(
            F.col("is_country_level"),
            F.col("country_iso3")
        )
        .otherwise(
            F.lit(None)
            .cast("string")
        )
    )

    .withColumn(
        "entity_class",

        F.when(
            F.col("entity_code") == "WLD",
            F.lit("WORLD")
        )

        .when(
            F.col("entity_code") == "CHI",
            F.lit("TERRITORY_GROUP")
        )

        .when(
            F.col("entity_code").isin(
                INCOME_GROUP_CODES
            ),
            F.lit("INCOME_GROUP")
        )

        .when(
            F.col("entity_code").isin(
                ECONOMIC_GROUP_CODES
            ),
            F.lit("ECONOMIC_GROUP")
        )

        .when(
            F.col("entity_type_raw")
            == "HISTORICAL_COUNTRY",
            F.lit("HISTORICAL_COUNTRY")
        )

        .when(
            F.col("is_country_level"),
            F.lit("COUNTRY_OR_TERRITORY")
        )

        .when(
            F.upper(
                F.coalesce(
                    F.col("entity_name"),
                    F.lit("")
                )
            ).rlike(
                r"INCOME"
            ),
            F.lit("INCOME_GROUP")
        )

        .when(
            F.upper(
                F.coalesce(
                    F.col("entity_name"),
                    F.lit("")
                )
            ).rlike(
                r"EURO AREA|EUROPEAN UNION|OECD"
            ),
            F.lit("ECONOMIC_GROUP")
        )

        .when(
            F.col("entity_type_raw")
            == "AGGREGATE",
            F.lit(
                "REGIONAL_OR_OTHER_AGGREGATE"
            )
        )
        
        .when(
            F.col("entity_type_raw") == "COUNTRY_OR_TERRITORY",
            F.lit("COUNTRY_OR_TERRITORY")
        )

        .otherwise(
            F.lit("OTHER_ENTITY")
        )
    )

    .withColumn(
        "aggregate_type",

        F.when(
            F.col("is_aggregate"),
            F.col("entity_class")
        )
        .otherwise(
            F.lit(None)
            .cast("string")
        )
    )

    .withColumn(
        "entity_key",

        F.concat(
            F.lit("ENT_"),
            F.col("entity_code")
        )
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
    )
)


dim_entity_df = (
    entity_linked_df

    .select(
        "entity_key",
        "entity_code",
        "entity_name",

        "entity_type_raw",
        "entity_class",

        "is_country_level",
        "is_aggregate",
        "aggregate_type",

        "canonical_country_iso3",
        "country_dimension_match",

        "iso2",

        "region_code",
        "region",

        "income_level_code",
        "income_level",

        "lending_type_code",
        "lending_type",

        "capital_city",
        "longitude",
        "latitude",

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
# VALIDATE ENTITY SEMANTICS
# ------------------------------------------------------------

validation = (
    dim_entity_df

    .agg(
        F.count("*")
        .alias("rows"),

        F.countDistinct(
            "entity_key"
        ).alias("unique_keys"),

        F.countDistinct(
            "entity_code"
        ).alias("unique_codes"),

        F.sum(
            F.col("is_country_level")
            .cast("int")
        ).alias("country_entities"),

        F.sum(
            F.col("is_aggregate")
            .cast("int")
        ).alias("aggregate_entities"),

        F.sum(
            F.when(
                F.col("entity_code").isNull()
                |
                (F.trim("entity_code") == ""),
                1
            ).otherwise(0)
        ).alias("null_codes"),

        F.sum(
            F.when(
                F.col("entity_name").isNull()
                |
                (F.trim("entity_name") == ""),
                1
            ).otherwise(0)
        ).alias("null_names")
    )

    .first()
)


semantic_check_df = (
    dim_entity_df

    .filter(
        F.col("entity_code").isin(
            "XKX",
            "CHI",
            "WLD",
            "HIC",
            "LIC"
        )
    )

    .select(
        "entity_code",
        "entity_name",
        "entity_type_raw",
        "entity_class",
        "is_country_level",
        "is_aggregate",
        "canonical_country_iso3",
        "country_dimension_match"
    )

    .orderBy("entity_code")
)


semantic_rows = {
    row["entity_code"]: row.asDict()

    for row in semantic_check_df.collect()
}


errors = []


if validation["rows"] == 0:
    errors.append("dim_entity is empty")

if validation["rows"] != validation["unique_keys"]:
    errors.append("duplicate entity keys")

if validation["rows"] != validation["unique_codes"]:
    errors.append("duplicate entity codes")

if validation["null_codes"]:
    errors.append("NULL entity codes")

if validation["null_names"]:
    errors.append("NULL entity names")


xkx = semantic_rows.get("XKX")

if not xkx:

    errors.append("XKX Kosovo is missing")

elif not (
    xkx["is_country_level"]
    and not xkx["is_aggregate"]
    and xkx["canonical_country_iso3"]
        == "XKX"
    and xkx["country_dimension_match"]
):

    errors.append(
        "XKX Kosovo classification is invalid"
    )


chi = semantic_rows.get("CHI")

if not chi:

    errors.append(
        "CHI Channel Islands is missing"
    )

elif not (
    not chi["is_country_level"]
    and chi["is_aggregate"]
    and chi["entity_class"]
        == "TERRITORY_GROUP"
    and chi["canonical_country_iso3"]
        is None
):

    errors.append(
        "CHI Channel Islands classification "
        "is invalid"
    )


wld = semantic_rows.get("WLD")

if not wld or not (
    wld["is_aggregate"]
    and wld["entity_class"] == "WORLD"
):

    errors.append(
        "WLD World classification is invalid"
    )


if errors:

    raise ValueError(
        "Entity dimension validation failed: "
        + "; ".join(errors)
    )


print(
    f"Entities      : "
    f"{validation['rows']:,}"
)

print(
    f"Country-level : "
    f"{validation['country_entities']:,}"
)

print(
    f"Aggregates    : "
    f"{validation['aggregate_entities']:,}"
)


display(semantic_check_df)


display(
    dim_entity_df

    .groupBy(
        "entity_class",
        "is_country_level",
        "is_aggregate"
    )

    .agg(
        F.count("*")
        .alias("entities")
    )

    .orderBy("entity_class")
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


TARGET_TABLE = "dbo.dim_entity"

if not spark.catalog.tableExists(TARGET_TABLE):
    dim_entity_df.write.format("delta").saveAsTable(TARGET_TABLE)
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_entity_df.alias("s"),
            "t.entity_key = s.entity_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source entities exist after MERGE
missing_rows = (
    dim_entity_df.select("entity_key")
    .join(
        spark.table(TARGET_TABLE).select("entity_key"),
        "entity_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} entities missing after MERGE")

saved_rows = spark.table(TARGET_TABLE).count()

print("DIM ENTITY MERGED")
print(f"Target        : {TARGET_TABLE}")
print(f"Entities      : {saved_rows:,}")
print(f"Country-level : {validation['country_entities']:,}")
print(f"Aggregates    : {validation['aggregate_entities']:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
