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

from functools import reduce

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable


SOURCE_SCHEMA = "dbo_1"
TARGET_TABLE = "dim_indicator"


def source_table(table_name):

    return spark.table(
        f"{SOURCE_SCHEMA}.{table_name}"
    )


print(f"Source schema: {SOURCE_SCHEMA}")
print(f"Target table : dbo.{TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# REGISTRY SCHEMA AND HELPER
# ------------------------------------------------------------

REGISTRY_COLUMNS = [
    "indicator_key",
    "indicator_code",
    "indicator_name",
    "domain",
    "unit",
    "source_system",
    "source_table",
    "temporal_grain",
    "indicator_origin",
    "population_dimension_embedded"
]


registry_schema = T.StructType([
    T.StructField("indicator_key", T.StringType(), False),
    T.StructField("indicator_code", T.StringType(), False),
    T.StructField("indicator_name", T.StringType(), False),
    T.StructField("domain", T.StringType(), False),
    T.StructField("unit", T.StringType(), True),
    T.StructField("source_system", T.StringType(), False),
    T.StructField("source_table", T.StringType(), False),
    T.StructField("temporal_grain", T.StringType(), False),
    T.StructField("indicator_origin", T.StringType(), False),
    T.StructField(
        "population_dimension_embedded",
        T.BooleanType(),
        False
    )
])


def build_registry(
    df,
    code_col,
    name_col,
    unit_col,
    source_system,
    source_table_name,
    domain,
    temporal_grain,
    population_dimension_embedded=False,
    indicator_origin="SOURCE_CODE"
):

    source_code = F.upper(
        F.trim(
            F.col(code_col)
            .cast("string")
        )
    )


    return (
        df

        .select(
            source_code.alias("indicator_code"),

            F.trim(
                F.col(name_col)
                .cast("string")
            ).alias("indicator_name"),

            F.col(unit_col)
                .cast("string")
                .alias("unit")
        )

        .filter(
            F.col("indicator_code").isNotNull()
            &
            (F.col("indicator_code") != "")
        )

        .groupBy("indicator_code")

        .agg(
            F.first(
                "indicator_name",
                ignorenulls=True
            ).alias("indicator_name"),

            F.first(
                "unit",
                ignorenulls=True
            ).alias("unit")
        )

        .select(
            F.concat(
                F.lit(f"{source_system}::"),
                F.col("indicator_code")
            ).alias("indicator_key"),

            "indicator_code",
            "indicator_name",

            F.lit(domain).alias("domain"),

            "unit",

            F.lit(source_system)
                .alias("source_system"),

            F.lit(source_table_name)
                .alias("source_table"),

            F.lit(temporal_grain)
                .alias("temporal_grain"),

            F.lit(indicator_origin)
                .alias("indicator_origin"),

            F.lit(
                population_dimension_embedded
            ).alias(
                "population_dimension_embedded"
            )
        )
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DIRECT SOURCE INDICATORS
# ------------------------------------------------------------

ref_df = source_table(
    "ref_indicator"
)


worldbank_df = build_registry(
    df=ref_df.filter(
        F.upper("source").contains(
            "WORLD BANK"
        )
    ),
    code_col="indicator_code",
    name_col="indicator_name",
    unit_col="unit",
    source_system="WORLD_BANK",
    source_table_name="silver_worldbank",
    domain="COUNTRY_CONTEXT",
    temporal_grain="ANNUAL"
)


who_df = build_registry(
    df=ref_df.filter(
        F.upper("source") == "WHO"
    ),
    code_col="indicator_code",
    name_col="indicator_name",
    unit_col="unit",
    source_system="WHO",
    source_table_name="silver_who",
    domain="HEALTH",
    temporal_grain="ANNUAL",
    population_dimension_embedded=True
)


ilo_parent_source = source_table(
    "silver_ilostat_parent_labour"
)

ilo_parent_df = build_registry(
    df=(
        ilo_parent_source
        .withColumn(
            "_indicator_name",
            F.lit(
                "Labour force participation "
                "by sex, household type and children"
            )
        )
        .withColumn(
            "_unit",
            F.lit("percent")
        )
    ),
    code_col="indicator_code",
    name_col="_indicator_name",
    unit_col="_unit",
    source_system="ILOSTAT",
    source_table_name="silver_ilostat_parent_labour",
    domain="PARENT_LABOUR",
    temporal_grain="ANNUAL",
    population_dimension_embedded=True
)


unicef_source = source_table(
    "silver_unicef_child_social_protection"
)

unicef_df = build_registry(
    df=(
        unicef_source
        .withColumn(
            "_indicator_name",
            F.lit(
                "Children covered by "
                "social protection systems"
            )
        )
    ),
    code_col="indicator_code",
    name_col="_indicator_name",
    unit_col="unit",
    source_system="UNICEF",
    source_table_name=(
        "silver_unicef_child_social_protection"
    ),
    domain="CHILD_SOCIAL_PROTECTION",
    temporal_grain="SNAPSHOT"
)


unhabitat_df = build_registry(
    df=source_table(
        "silver_unhabitat_housing"
    ),
    code_col="indicator_code",
    name_col="indicator_name",
    unit_col="unit",
    source_system="UNHABITAT",
    source_table_name="silver_unhabitat_housing",
    domain="HOUSING",
    temporal_grain="ANNUAL"
)


print(
    "Direct-source indicators:",
    sum(
        df.count()
        for df in [
            worldbank_df,
            who_df,
            ilo_parent_df,
            unicef_df,
            unhabitat_df
        ]
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SPECIAL SOURCE INDICATORS
# ------------------------------------------------------------

# FAOSTAT:
# Remove F/M suffix because population group is
# already stored separately.

faostat_source = source_table(
    "silver_faostat_food_security"
)


faostat_df = build_registry(
    df=(
        faostat_source

        .withColumn(
            "_normalized_code",

            F.regexp_replace(
                F.col("indicator_code")
                    .cast("string"),
                r"[FM]$",
                ""
            )
        )

        .withColumn(
            "_normalized_name",

            F.regexp_replace(
                F.col("indicator_name"),
                r"(?i)\s*-\s*(female|male).*$",
                ""
            )
        )
    ),
    code_col="_normalized_code",
    name_col="_normalized_name",
    unit_col="unit",
    source_system="FAOSTAT",
    source_table_name="silver_faostat_food_security",
    domain="FOOD_SECURITY",
    temporal_grain="MULTI_YEAR_PERIOD",
    population_dimension_embedded=True,
    indicator_origin="SOURCE_CODE_NORMALIZED"
)


# ILO Care:
# No stable universal code, so derive one from
# topic + indicator name.
ilo_care_source = source_table(
    "silver_ilo_care_policy"
)


ilo_care_df = (
    ilo_care_source

    .select(
        F.trim("topic").alias("topic"),
        F.trim("indicator_name")
            .alias("indicator_name")
    )

    .filter(
        F.col("indicator_name").isNotNull()
    )

    .distinct()

    .withColumn(
        "indicator_code",

        F.concat(
            F.lit("ILOCARE_"),

            F.upper(
                F.substring(
                    F.sha2(
                        F.concat_ws(
                            "||",
                            F.coalesce(
                                F.col("topic"),
                                F.lit("")
                            ),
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

    .select(
        F.concat(
            F.lit("ILOCARE::"),
            F.col("indicator_code")
        ).alias("indicator_key"),

        "indicator_code",
        "indicator_name",

        F.lit("FAMILY_POLICY")
            .alias("domain"),

        F.lit(None)
            .cast("string")
            .alias("unit"),

        F.lit("ILOCARE")
            .alias("source_system"),

        F.lit("silver_ilo_care_policy")
            .alias("source_table"),

        F.lit("REFERENCE_YEAR")
            .alias("temporal_grain"),

        F.lit("DERIVED_SOURCE_ROW")
            .alias("indicator_origin"),

        F.lit(False)
            .alias(
                "population_dimension_embedded"
            )
    )
)


print(
    "FAOSTAT indicators:",
    faostat_df.count()
)

print(
    "ILO Care indicators:",
    ilo_care_df.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SYNTHETIC INDICATORS AND COMBINE
# ------------------------------------------------------------

SYNTHETIC_INDICATORS = [

    # UCDP
    (
        "UCDP_CONFLICT_EVENT_COUNT",
        "Conflict event count",
        "CONFLICT",
        "events",
        "UCDP",
        "silver_ucdp_event",
        "ANNUAL_DERIVED",
        False
    ),
    (
        "UCDP_CONFLICT_DEATHS_BEST",
        "Conflict-related deaths, best estimate",
        "CONFLICT",
        "persons",
        "UCDP",
        "silver_ucdp_event",
        "ANNUAL_DERIVED",
        False
    ),
    (
        "UCDP_CIVILIAN_DEATHS",
        "Civilian deaths",
        "CONFLICT",
        "persons",
        "UCDP",
        "silver_ucdp_event",
        "ANNUAL_DERIVED",
        False
    ),
    (
        "UCDP_ACTIVE_CONFLICTS",
        "Active conflicts",
        "CONFLICT",
        "conflicts",
        "UCDP",
        "silver_ucdp_country_year",
        "ANNUAL",
        False
    ),
    (
        "UCDP_CONFLICT_ONSET",
        "Conflict onset indicator",
        "CONFLICT",
        "flag",
        "UCDP",
        "silver_ucdp_onset_country_year",
        "ANNUAL",
        False
    ),
    (
        "UCDP_CONFLICT_TERMINATION",
        "Conflict termination indicator",
        "CONFLICT",
        "flag",
        "UCDP",
        "silver_ucdp_termination",
        "EVENT_YEAR",
        False
    ),
    (
        "UCDP_EXTERNAL_SUPPORT",
        "External support indicator",
        "CONFLICT",
        "flag",
        "UCDP",
        "silver_ucdp_external_support",
        "ANNUAL",
        False
    ),

    # IDMC
    (
        "IDMC_CONFLICT_IDP_STOCK",
        "Conflict internal displacement stock",
        "DISPLACEMENT",
        "persons",
        "IDMC",
        "silver_idmc_displacement",
        "ANNUAL",
        False
    ),
    (
        "IDMC_CONFLICT_NEW_DISPLACEMENTS",
        "Conflict internal displacements",
        "DISPLACEMENT",
        "movements",
        "IDMC",
        "silver_idmc_displacement",
        "ANNUAL",
        False
    ),
    (
        "IDMC_DISASTER_IDP_STOCK",
        "Disaster internal displacement stock",
        "DISPLACEMENT",
        "persons",
        "IDMC",
        "silver_idmc_displacement",
        "ANNUAL",
        False
    ),
    (
        "IDMC_DISASTER_NEW_DISPLACEMENTS",
        "Disaster internal displacements",
        "DISPLACEMENT",
        "movements",
        "IDMC",
        "silver_idmc_displacement",
        "ANNUAL",
        False
    ),

    # UNHCR
    (
        "UNHCR_REFUGEES_ABROAD",
        "Refugees from country of origin",
        "DISPLACEMENT",
        "persons",
        "UNHCR",
        "silver_unhcr_forced_displacement",
        "ANNUAL_DERIVED",
        True
    ),
    (
        "UNHCR_REFUGEES_HOSTED",
        "Refugees hosted by country",
        "DISPLACEMENT",
        "persons",
        "UNHCR",
        "silver_unhcr_forced_displacement",
        "ANNUAL_DERIVED",
        True
    ),
    (
        "UNHCR_ASYLUM_SEEKERS_ABROAD",
        "Asylum seekers from country of origin",
        "DISPLACEMENT",
        "persons",
        "UNHCR",
        "silver_unhcr_forced_displacement",
        "ANNUAL_DERIVED",
        True
    ),
    (
        "UNHCR_ASYLUM_SEEKERS_HOSTED",
        "Asylum seekers hosted by country",
        "DISPLACEMENT",
        "persons",
        "UNHCR",
        "silver_unhcr_forced_displacement",
        "ANNUAL_DERIVED",
        True
    )
]


synthetic_base_df = spark.createDataFrame(
    SYNTHETIC_INDICATORS,
    [
        "indicator_code",
        "indicator_name",
        "domain",
        "unit",
        "source_system",
        "source_table",
        "temporal_grain",
        "population_dimension_embedded"
    ]
)


synthetic_df = (
    synthetic_base_df

    .withColumn(
        "indicator_key",

        F.concat_ws(
            "::",
            "source_system",
            "indicator_code"
        )
    )

    .withColumn(
        "indicator_origin",
        F.lit("SYNTHETIC_MEASURE")
    )

    .select(
        *REGISTRY_COLUMNS
    )
)


registry_frames = [
    worldbank_df,
    who_df,
    faostat_df,
    ilo_parent_df,
    ilo_care_df,
    unicef_df,
    unhabitat_df,
    synthetic_df
]


dim_indicator_df = (
    reduce(
        lambda left, right:
            left.unionByName(right),
        registry_frames
    )

    .dropDuplicates([
        "indicator_key"
    ])

    .withColumn(
        "is_active",
        F.lit(True)
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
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


TARGET_TABLE = "dbo.dim_indicator"

if not spark.catalog.tableExists(TARGET_TABLE):

    (
        dim_indicator_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )

else:

    target_columns = set(
        spark.table(TARGET_TABLE).columns
    )

    technical_columns = [
        c for c in dim_indicator_df.columns
        if c in target_columns
        and c not in {
            "created_at_utc",
            "is_active"
        }
    ]

    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_indicator_df.alias("s"),
            "t.indicator_key = s.indicator_key"
        )
        .whenMatchedUpdate(
            set={
                c: f"s.`{c}`"
                for c in technical_columns
                if c != "indicator_key"
            }
        )
        .whenNotMatchedInsert(
            values={
                c: f"s.`{c}`"
                for c in dim_indicator_df.columns
            }
        )
        .execute()
    )


missing_rows = (
    dim_indicator_df.select("indicator_key")
    .join(
        spark.table(TARGET_TABLE).select("indicator_key"),
        "indicator_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} indicators missing after MERGE"
    )


print("DIM INDICATOR MERGED")
print(f"Target     : {TARGET_TABLE}")
print(f"Indicators : {spark.table(TARGET_TABLE).count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
