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

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable


TARGET_TABLE = "dbo.dim_indicator"

METADATA_VERSION = "1.0"

metadata_updated_at = datetime.now(
    timezone.utc
)


RESEARCH_METADATA_COLUMNS = [
    "research_domain",
    "primary_role",

    "use_as_outcome",
    "use_as_predictor",
    "use_as_mediator",
    "use_as_moderator",
    "use_as_control",

    "preferred_direction",

    "allows_lag_analysis",
    "allowed_lags",

    "include_in_core_analysis",
    "research_notes",

    "metadata_version",
    "metadata_updated_at_utc"
]


indicator_source_df = spark.table(
    TARGET_TABLE
)


existing_metadata_columns = [
    column_name
    for column_name in RESEARCH_METADATA_COLUMNS
    if column_name in indicator_source_df.columns
]


indicator_df = (
    indicator_source_df

    .drop(
        *existing_metadata_columns
    )
)


input_rows = indicator_df.count()


if input_rows == 0:

    raise ValueError(
        "dim_indicator is empty"
    )


print(f"Source/target   : {TARGET_TABLE}")
print(f"Indicators      : {input_rows:,}")
print(f"Metadata version: {METADATA_VERSION}")

print(
    "Previous metadata columns removed: "
    f"{existing_metadata_columns}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RESEARCH OVERRIDES
# ------------------------------------------------------------

OVERRIDE_COLUMNS = [
    "indicator_key",
    "research_domain_override",
    "primary_role_override",
    "use_as_outcome_override",
    "use_as_predictor_override",
    "use_as_mediator_override",
    "use_as_moderator_override",
    "use_as_control_override",
    "preferred_direction_override",
    "allows_lag_analysis_override",
    "allowed_lags_override",
    "include_in_core_analysis_override",
    "research_notes_override"
]


OVERRIDES = [

    # ========================================================
    # WORLD BANK
    # ========================================================

    (
        "WORLD_BANK::SP.DYN.TFRT.IN",
        "FERTILITY",
        "OUTCOME",
        True, False, False, False, False,
        "CONTEXT_DEPENDENT",
        False,
        "0",
        True,
        "Primary fertility outcome: births per woman."
    ),

    (
        "WORLD_BANK::NY.GDP.PCAP.CD",
        "ECONOMIC_CAPACITY",
        "CONTROL",
        False, True, False, False, True,
        "CONTEXT_DEPENDENT",
        True,
        "0,1,2,3,5",
        True,
        "Income and economic-capacity control."
    ),

    (
        "WORLD_BANK::FP.CPI.TOTL.ZG",
        "ECONOMIC_PRESSURE",
        "EXPOSURE",
        False, True, True, False, True,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3",
        True,
        "Inflation as household purchasing-power pressure."
    ),

    (
        "WORLD_BANK::SL.UEM.TOTL.ZS",
        "ECONOMIC_PRESSURE",
        "EXPOSURE",
        False, True, True, False, True,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3",
        True,
        "Unemployment as economic insecurity."
    ),

    (
        "WORLD_BANK::SP.POP.TOTL",
        "DEMOGRAPHY",
        "CONTEXT",
        False, False, False, False, True,
        "NEUTRAL",
        False,
        "0",
        True,
        "Population denominator and demographic context."
    ),

    (
        "WORLD_BANK::SP.URB.TOTL.IN.ZS",
        "DEMOGRAPHY",
        "CONTROL",
        False, True, False, False, True,
        "CONTEXT_DEPENDENT",
        True,
        "0,1,2,3",
        True,
        "Urbanisation context."
    ),

    (
        "WORLD_BANK::SH.XPD.CHEX.GD.ZS",
        "HEALTH_SYSTEM_CAPACITY",
        "CONTROL",
        False, True, True, True, True,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3",
        True,
        "Health-system financing context."
    ),

    (
        "WORLD_BANK::MS.MIL.XPND.CD",
        "CONFLICT_CONTEXT",
        "CONTEXT",
        False, True, False, False, True,
        "CONTEXT_DEPENDENT",
        True,
        "0,1,2,3,5",
        False,
        "Military expenditure is contextual and is not "
        "equivalent to conflict exposure."
    ),


    # ========================================================
    # WHO: REPRODUCTIVE AND MATERNAL CAPACITY
    # ========================================================

    (
        "WHO::FAMILY_PLANNING_MODERN",
        "REPRODUCTIVE_HEALTH",
        "MEDIATOR",
        True, True, True, True, False,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3",
        True,
        "Family-planning need satisfied with modern methods."
    ),

    (
        "WHO::MDG_0000000025",
        "MATERNAL_HEALTH",
        "MEDIATOR",
        True, True, True, True, False,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3",
        True,
        "Births attended by skilled health personnel."
    ),

    (
        "WHO::MDG_0000000026",
        "MATERNAL_HEALTH",
        "OUTCOME",
        True, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Maternal mortality is an outcome of reproductive "
        "capacity and a possible mediator toward fertility."
    ),

    (
        "WHO::NEONATAL_MORTALITY",
        "CHILD_HEALTH",
        "OUTCOME",
        True, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Neonatal survival outcome."
    ),

    (
        "WHO::UNDER_FIVE_MORTALITY",
        "CHILD_HEALTH",
        "OUTCOME",
        True, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Child-survival outcome with sex, age and "
        "wealth breakdowns."
    ),

    (
        "WHO::UHC_INDEX_REPORTED",
        "HEALTH_SYSTEM_CAPACITY",
        "MODERATOR",
        False, True, True, True, True,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3",
        True,
        "Potential moderator of conflict and displacement "
        "effects on reproductive outcomes."
    ),

    (
        "WHO::HWF_0001",
        "HEALTH_SYSTEM_CAPACITY",
        "CONTROL",
        False, True, True, True, True,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3",
        True,
        "Physician density."
    ),

    (
        "WHO::HWF_0006",
        "HEALTH_SYSTEM_CAPACITY",
        "CONTROL",
        False, True, True, True, True,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3",
        True,
        "Nursing and midwifery density."
    ),


    # ========================================================
    # HOUSING
    # ========================================================

    (
        "UNHABITAT::SLUM_INFORMAL",
        "HOUSING_ADEQUACY",
        "MEDIATOR",
        False, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Structural inability to access adequate formal "
        "urban housing."
    ),

    (
        "UNHABITAT::HOUSING_COST_OVERBURDEN",
        "HOUSING_AFFORDABILITY",
        "MEDIATOR",
        False, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3",
        True,
        "Direct housing-cost pressure. Threshold must remain "
        "30% or 40% as reported."
    ),


    # ========================================================
    # FOOD SECURITY
    # ========================================================

    (
        "FAOSTAT::210041",
        "FOOD_SECURITY",
        "MEDIATOR",
        False, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3",
        True,
        "Undernourishment, multi-year period."
    ),

    (
        "FAOSTAT::210091",
        "FOOD_SECURITY",
        "MEDIATOR",
        False, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3",
        True,
        "Moderate or severe food insecurity with total, "
        "female and male population groups."
    ),

    (
        "FAOSTAT::210401",
        "FOOD_SECURITY",
        "MEDIATOR",
        False, True, True, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3",
        True,
        "Severe food insecurity with total, female and "
        "male population groups."
    ),


    # ========================================================
    # PARENT LABOUR
    # ========================================================

    (
        "ILOSTAT::GED_PLFP_SEX_HHT_CHL_RT_A",
        "PARENT_LABOUR",
        "MEDIATOR",
        False, True, True, True, False,
        "CONTEXT_DEPENDENT",
        True,
        "0,1,2,3",
        True,
        "Labour participation varies by sex, household type "
        "and presence of children."
    ),


    # ========================================================
    # CHILD SOCIAL PROTECTION
    # ========================================================

    (
        "UNICEF::SPP_CHLD_SOC_PROT",
        "CHILD_SOCIAL_PROTECTION",
        "MODERATOR",
        False, True, False, True, False,
        "HIGHER_IS_BETTER",
        False,
        "0",
        False,
        "Contextual 2024 snapshot; do not forward-fill."
    ),


    # ========================================================
    # UCDP
    # ========================================================

    (
        "UCDP::UCDP_CONFLICT_EVENT_COUNT",
        "CONFLICT",
        "EXPOSURE",
        False, True, False, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Annual conflict-event exposure."
    ),

    (
        "UCDP::UCDP_CONFLICT_DEATHS_BEST",
        "CONFLICT",
        "EXPOSURE",
        False, True, False, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Best estimate of conflict-related deaths."
    ),

    (
        "UCDP::UCDP_CIVILIAN_DEATHS",
        "CONFLICT",
        "EXPOSURE",
        False, True, False, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Conflict impact on civilians."
    ),

    (
        "UCDP::UCDP_ACTIVE_CONFLICTS",
        "CONFLICT",
        "EXPOSURE",
        False, True, False, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Number of active conflicts."
    ),

    (
        "UCDP::UCDP_CONFLICT_ONSET",
        "CONFLICT",
        "EXPOSURE",
        False, True, False, False, False,
        "HIGHER_IS_WORSE",
        True,
        "0,1,2,3,5",
        True,
        "Conflict-onset event marker."
    ),

    (
        "UCDP::UCDP_CONFLICT_TERMINATION",
        "CONFLICT",
        "EXPOSURE",
        False, True, False, False, False,
        "HIGHER_IS_BETTER",
        True,
        "0,1,2,3,5",
        True,
        "Conflict-termination marker."
    ),

    (
        "UCDP::UCDP_EXTERNAL_SUPPORT",
        "CONFLICT",
        "CONTEXT",
        False, True, False, True, True,
        "CONTEXT_DEPENDENT",
        True,
        "0,1,2,3",
        False,
        "External support may modify conflict intensity "
        "or duration."
    ),
]



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE OVERRIDE DATAFRAME
# ------------------------------------------------------------

override_schema = T.StructType([
    T.StructField(
        "indicator_key",
        T.StringType(),
        False
    ),
    T.StructField(
        "research_domain_override",
        T.StringType(),
        False
    ),
    T.StructField(
        "primary_role_override",
        T.StringType(),
        False
    ),
    T.StructField(
        "use_as_outcome_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "use_as_predictor_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "use_as_mediator_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "use_as_moderator_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "use_as_control_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "preferred_direction_override",
        T.StringType(),
        False
    ),
    T.StructField(
        "allows_lag_analysis_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "allowed_lags_override",
        T.StringType(),
        False
    ),
    T.StructField(
        "include_in_core_analysis_override",
        T.BooleanType(),
        False
    ),
    T.StructField(
        "research_notes_override",
        T.StringType(),
        False
    )
])


override_df = spark.createDataFrame(
    OVERRIDES,
    schema=override_schema
)


duplicate_overrides = (
    override_df
    .groupBy("indicator_key")
    .count()
    .filter(F.col("count") > 1)
    .count()
)


unknown_overrides = (
    override_df
    .join(
        indicator_df.select("indicator_key"),
        on="indicator_key",
        how="left_anti"
    )
)


if duplicate_overrides:
    raise ValueError(
        "Duplicate research metadata overrides found"
    )


if unknown_overrides.limit(1).count():

    print(
        "WARNING: Overrides not found "
        "in dim_indicator:"
    )

    display(unknown_overrides)


print(
    f"Explicit overrides: "
    f"{override_df.count():,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# APPLY DEFAULTS AND OVERRIDES
# ------------------------------------------------------------

DOMAIN_ROLE_MAP = {
    "CONFLICT": "EXPOSURE",
    "DISPLACEMENT": "MEDIATOR",
    "HOUSING": "MEDIATOR",
    "FOOD_SECURITY": "MEDIATOR",
    "PARENT_LABOUR": "MEDIATOR",
    "FAMILY_POLICY": "MODERATOR",
    "CHILD_SOCIAL_PROTECTION": "MODERATOR",
    "HEALTH": "CONTEXT",
    "COUNTRY_CONTEXT": "CONTEXT"
}


DIRECTION_MAP = {
    "CONFLICT": "HIGHER_IS_WORSE",
    "DISPLACEMENT": "HIGHER_IS_WORSE",
    "HOUSING": "HIGHER_IS_WORSE",
    "FOOD_SECURITY": "HIGHER_IS_WORSE",
    "FAMILY_POLICY": "HIGHER_IS_BETTER",
    "CHILD_SOCIAL_PROTECTION": "HIGHER_IS_BETTER"
}


def map_literal(mapping):

    items = []

    for key, value in mapping.items():
        items.extend([
            F.lit(key),
            F.lit(value)
        ])

    return F.create_map(*items)


role_map = map_literal(
    DOMAIN_ROLE_MAP
)

direction_map = map_literal(
    DIRECTION_MAP
)


mediator_domains = [
    "DISPLACEMENT",
    "HOUSING",
    "FOOD_SECURITY",
    "PARENT_LABOUR",
    "HEALTH"
]


predictor_domains = [
    "CONFLICT",
    "DISPLACEMENT",
    "HOUSING",
    "FOOD_SECURITY",
    "PARENT_LABOUR",
    "FAMILY_POLICY",
    "HEALTH",
    "COUNTRY_CONTEXT",
    "CHILD_SOCIAL_PROTECTION"
]


moderator_domains = [
    "FAMILY_POLICY",
    "CHILD_SOCIAL_PROTECTION"
]


base_df = (
    indicator_df

    .withColumn(
        "_research_domain",
        F.col("domain")
    )

    .withColumn(
        "_primary_role",
        F.coalesce(
            F.element_at(
                role_map,
                F.col("domain")
            ),
            F.lit("CONTEXT")
        )
    )

    .withColumn(
        "_preferred_direction",
        F.coalesce(
            F.element_at(
                direction_map,
                F.col("domain")
            ),
            F.lit("CONTEXT_DEPENDENT")
        )
    )

    .withColumn(
        "_use_as_outcome",
        F.lit(False)
    )

    .withColumn(
        "_use_as_predictor",
        F.col("domain").isin(
            predictor_domains
        )
    )

    .withColumn(
        "_use_as_mediator",
        F.col("domain").isin(
            mediator_domains
        )
    )

    .withColumn(
        "_use_as_moderator",
        F.col("domain").isin(
            moderator_domains
        )
    )

    .withColumn(
        "_use_as_control",
        F.col("domain")
        == "COUNTRY_CONTEXT"
    )

    .withColumn(
        "_allows_lag_analysis",
        F.col("temporal_grain").isin(
            "ANNUAL",
            "ANNUAL_DERIVED",
            "MULTI_YEAR_PERIOD",
            "EVENT_YEAR"
        )
    )

    .withColumn(
        "_allowed_lags",

        F.when(
            F.col("temporal_grain")
            == "SNAPSHOT",
            F.lit("0")
        )

        .when(
            F.col("temporal_grain")
            == "REFERENCE_YEAR",
            F.lit("0,1,2,3,5")
        )

        .otherwise(
            F.lit("0,1,2,3")
        )
    )

    .withColumn(
        "_include_in_core_analysis",

        F.col("temporal_grain")
        != "SNAPSHOT"
    )
)


enriched_df = (
    base_df

    .join(
        F.broadcast(override_df),
        on="indicator_key",
        how="left"
    )

    .select(
        *indicator_df.columns,

        F.coalesce(
            "research_domain_override",
            "_research_domain"
        ).alias("research_domain"),

        F.coalesce(
            "primary_role_override",
            "_primary_role"
        ).alias("primary_role"),

        F.coalesce(
            "use_as_outcome_override",
            "_use_as_outcome"
        ).alias("use_as_outcome"),

        F.coalesce(
            "use_as_predictor_override",
            "_use_as_predictor"
        ).alias("use_as_predictor"),

        F.coalesce(
            "use_as_mediator_override",
            "_use_as_mediator"
        ).alias("use_as_mediator"),

        F.coalesce(
            "use_as_moderator_override",
            "_use_as_moderator"
        ).alias("use_as_moderator"),

        F.coalesce(
            "use_as_control_override",
            "_use_as_control"
        ).alias("use_as_control"),

        F.coalesce(
            "preferred_direction_override",
            "_preferred_direction"
        ).alias("preferred_direction"),

        F.coalesce(
            "allows_lag_analysis_override",
            "_allows_lag_analysis"
        ).alias("allows_lag_analysis"),

        F.coalesce(
            "allowed_lags_override",
            "_allowed_lags"
        ).alias("allowed_lags"),

        F.coalesce(
            "include_in_core_analysis_override",
            "_include_in_core_analysis"
        ).alias("include_in_core_analysis"),

        F.coalesce(
            "research_notes_override",
            F.lit("")
        ).alias("research_notes"),

        F.lit(METADATA_VERSION)
            .alias("metadata_version"),

        F.lit(metadata_updated_at)
            .alias("metadata_updated_at_utc")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# STANDARDIZE INDICATOR UNITS
# ------------------------------------------------------------

enriched_df = (
    enriched_df

    .withColumn(
        "unit",

        F.when(
            F.col("indicator_key")
            == "WORLD_BANK::SP.DYN.TFRT.IN",

            F.lit("births per woman")
        )

        .otherwise(
            F.when(
                F.trim(
                    F.coalesce(
                        F.col("unit"),
                        F.lit("")
                    )
                ) == "",

                F.lit(None)
                .cast("string")
            )

            .otherwise(
                F.trim(
                    F.col("unit")
                )
            )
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
# VALIDATE, SAVE AND SUMMARIZE
# ------------------------------------------------------------

validation = (
    enriched_df

    .agg(
        F.count("*")
            .alias("rows"),

        F.countDistinct(
            "indicator_key"
        ).alias("unique_keys"),

        F.sum(
            F.when(
                F.col("research_domain").isNull()
                |
                (F.trim("research_domain") == ""),
                1
            ).otherwise(0)
        ).alias("null_domains"),

        F.sum(
            F.when(
                F.col("primary_role").isNull()
                |
                (F.trim("primary_role") == ""),
                1
            ).otherwise(0)
        ).alias("null_roles"),

        F.sum(
            F.when(
                F.col("allowed_lags").isNull()
                |
                (F.trim("allowed_lags") == ""),
                1
            ).otherwise(0)
        ).alias("null_lags"),

        F.sum(
            F.col("include_in_core_analysis")
            .cast("int")
        ).alias("core_indicators"),

        F.sum(
            F.col("use_as_outcome")
            .cast("int")
        ).alias("outcomes")
    )

    .first()
)


if validation["rows"] != input_rows:
    raise ValueError(
        "Indicator row count changed during enrichment"
    )

if validation["rows"] != validation["unique_keys"]:
    raise ValueError(
        "Duplicate indicator keys after enrichment"
    )

if (
    validation["null_domains"]
    or validation["null_roles"]
    or validation["null_lags"]
):
    raise ValueError(
        "Incomplete indicator research metadata"
    )


display(
    enriched_df

    .groupBy(
        "research_domain",
        "primary_role"
    )

    .agg(
        F.count("*")
        .alias("indicators"),

        F.sum(
            F.col("include_in_core_analysis")
            .cast("int")
        ).alias("core_indicators")
    )

    .orderBy(
        "research_domain",
        "primary_role"
    )
)



TARGET_TABLE = "dbo.dim_indicator"

RESEARCH_COLUMNS = [
    "research_domain",
    "primary_role",
    "use_as_outcome",
    "use_as_predictor",
    "use_as_mediator",
    "use_as_moderator",
    "use_as_control",
    "preferred_direction",
    "allows_lag_analysis",
    "allowed_lags",
    "include_in_core_analysis",
    "research_notes",
    "metadata_version",
    "metadata_updated_at_utc"
]

# Include the corrected indicator unit.
UPDATE_COLUMNS = RESEARCH_COLUMNS + ["unit"]

# Break lineage because source and target are the same table.
snapshot_df = spark.createDataFrame(
    enriched_df.collect(),
    schema=enriched_df.schema
)

(
    DeltaTable.forName(spark, TARGET_TABLE)
    .alias("t")
    .merge(
        snapshot_df.alias("s"),
        "t.indicator_key = s.indicator_key"
    )
    .whenMatchedUpdate(
        set={
            c: f"s.`{c}`"
            for c in UPDATE_COLUMNS
        }
    )
    .execute()
)

# Verify all source indicators were matched.
matched_rows = (
    snapshot_df.select("indicator_key")
    .join(
        spark.table(TARGET_TABLE).select("indicator_key"),
        "indicator_key",
        "left_semi"
    )
    .count()
)

if matched_rows != input_rows:
    raise ValueError(
        "Indicator research metadata MERGE mismatch"
    )

print("INDICATOR RESEARCH METADATA MERGED")
print(f"Target     : {TARGET_TABLE}")
print(f"Indicators : {matched_rows:,}")
print(f"Version    : {METADATA_VERSION}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
