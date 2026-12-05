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

# Global Resilience Analytics
## NB_ANL_Panel | Country-Year Analytical Foundation

### Purpose

Build a reusable country-year analytical dataset to study how
conflict, forced displacement and socioeconomic destabilization
relate to fertility outcomes.

The panel supports:

- Concurrent relationships
- Delayed fertility responses
- Potential fertility postponement and recovery
- Economic conditions as predictors or controls
- Subsequent analysis of health and living conditions

### Data sources

- World Bank: fertility and country context
- UCDP: conflict intensity
- IDMC: internal displacement

### Methodology

1. Build a country-year backbone from available observations.
2. Include modern canonical country-level entities.
3. Preserve observations even when other indicators are missing.
4. Join indicators without requiring complete overlap.
5. Generate lags using actual calendar years.

### Important limitations

- Missing conflict observations are not automatically zero conflict.
- IDP stock and new displacements are different measures.
- Missing values remain NULL.
- World Bank regional and income aggregates are excluded.
- Historical countries are not automatically mapped to modern states.
- Total fertility rate does not directly measure fertility intentions.
- Lagged associations do not establish causality.

### Output

An in-memory analytical DataFrame named `panel`.

No Gold tables are modified.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# ============================================================
# COUNTRY-YEAR BACKBONE
# ============================================================

from pyspark.sql import functions as F

# Modern canonical countries only.
# Excludes aggregates and historical entities from this panel.
countries = (
    spark.table("dbo.dim_entity")
    .filter(
        (F.col("is_country_level") == True) &
        (F.col("is_aggregate") == False) &
        F.col("canonical_country_iso3").isNotNull()
    )
    .select("entity_key", "entity_name", "canonical_country_iso3")
    .dropDuplicates(["entity_key"])
)

# Existing Gold Facts used in the analytical foundation.
TABLES = {
    "fertility": "fact_fertility",
    "context": "fact_country_context",
    "conflict": "fact_conflict_country_year",
    "displacement": "fact_internal_displacement_country_year"
}

# Union of available country-year observations.
# No requirement for all sources to overlap.
backbone = None

for table in TABLES.values():

    keys = (
        spark.table(f"dbo.{table}")
        .select("entity_key", "year_key")
        .distinct()
    )

    backbone = keys if backbone is None else backbone.union(keys)

backbone = (
    backbone.distinct()
    .join(countries, "entity_key", "inner")
)

print("Country-year backbone:", backbone.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# ANALYTICAL MEASURES
# ============================================================

# Fertility: one indicator in the existing Gold Fact.
fertility = (
    spark.table("dbo.fact_fertility")
    .select(
        "entity_key", "year_key",
        F.col("value").alias("fertility_rate")
    )
)

# World Bank socioeconomic indicators.
# Convert long-format observations to country-year columns.
context_codes = {
    "NY.GDP.PCAP.CD": "gdp_per_capita",
    "FP.CPI.TOTL.ZG": "inflation_pct",
    "SL.UEM.TOTL.ZS": "unemployment_pct",
    "SP.POP.TOTL": "population",
    "SP.URB.TOTL.IN.ZS": "urban_population_pct",
    "SH.XPD.CHEX.GD.ZS": "health_expenditure_gdp_pct",
    "MS.MIL.XPND.CD": "military_expenditure_usd"
}

# Resolve indicators through the Gold registry.
indicator_map = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("indicator_code").isin(list(context_codes)))
    .select("indicator_key", "indicator_code")
)

context = (
    spark.table("dbo.fact_country_context")
    .join(indicator_map, "indicator_key")
    .groupBy("entity_key", "year_key")
    .pivot("indicator_code", list(context_codes))
    .agg(F.first("value"))
)

for code, label in context_codes.items():
    context = context.withColumnRenamed(code, label)

# UCDP conflict measures.
conflict = spark.table("dbo.fact_conflict_country_year").select(
    "entity_key", "year_key",
    "conflict_event_count",
    "active_conflict_count",
    "deaths_best",
    "civilian_deaths",
    "conflict_active_flag"
)

# IDMC internal displacement measures.
displacement = spark.table(
    "dbo.fact_internal_displacement_country_year"
).select(
    "entity_key", "year_key",
    "conflict_idp_stock",
    "conflict_new_displacements",
    "disaster_idp_stock",
    "disaster_new_displacements"
)

# Left joins preserve the complete country-year backbone.
panel = backbone

for df in [fertility, context, conflict, displacement]:
    panel = panel.join(df, ["entity_key", "year_key"], "left")

print("Analytical panel:", panel.count(), "rows")
display(panel.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CALENDAR LAGS & VALIDATION
# ============================================================

# Purpose:
# Add historical conflict and displacement measures for
# studying delayed fertility responses and crisis effects.

# Method:
# Match year t with observations from t-1, t-3 and t-5.
# Use calendar-year joins, not row-based F.lag().

# Rules:
# - Preserve all country-year observations.
# - Keep missing exposure values as NULL.
# - Do not interpret missing conflict records as zero.
# - Do not modify Gold tables.

LAGS = [1, 3, 5]

LAG_MEASURES = [
    "conflict_event_count",
    "deaths_best",
    "conflict_idp_stock",
    "conflict_new_displacements"
]

# Fixed source prevents recursive Spark lineage growth.
base = panel.select(
    "entity_key", "year_key", *LAG_MEASURES
)

for lag in LAGS:

    historical = base.select(
        "entity_key",
        (F.col("year_key") + lag).alias("year_key"),
        *[
            F.col(c).alias(f"{c}_lag{lag}")
            for c in LAG_MEASURES
        ]
    )

    panel = panel.join(
        historical,
        ["entity_key", "year_key"],
        "left"
    )

# Validate country-year grain and completeness of keys.
rows = panel.count()

duplicates = (
    panel.groupBy("entity_key", "year_key")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

null_keys = panel.filter(
    F.col("entity_key").isNull() |
    F.col("year_key").isNull()
).count()

assert duplicates == 0, "Duplicate country-year combinations"
assert null_keys == 0, "NULL analytical keys"

print("ANALYTICAL PANEL READY")
print(f"Rows       : {rows}")
print(f"Countries  : {panel.select('entity_key').distinct().count()}")
print(f"Years      : {panel.select('year_key').distinct().count()}")
print(f"Columns    : {len(panel.columns)}")
print(f"Duplicates : {duplicates}")
print(f"NULL keys  : {null_keys}")
print(f"Lags       : {LAGS}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
