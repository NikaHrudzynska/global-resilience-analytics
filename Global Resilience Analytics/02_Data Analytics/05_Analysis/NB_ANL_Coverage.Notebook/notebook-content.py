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
## NB_ANL_Coverage | Research Data Availability

### Purpose

Assess whether existing Gold data can support research on how
conflict, displacement and socioeconomic destabilization relate to:

- Women's reproductive and maternal health
- Housing, food security and living conditions
- Economic stability and family support
- Fertility outcomes and potential postponement
- Women's ability to have and raise children

### Methodology

1. Measure geographic, temporal and indicator coverage.
2. Evaluate concurrent and lagged data availability.
3. Identify feasible research samples without requiring all
   datasets to overlap simultaneously.

### Rules

- Read existing Gold tables only.
- Preserve missing values.
- Exclude aggregates from country-level comparisons.
- Do not automatically map historical entities to modern countries.
- Do not interpret missing conflict records as zero conflict.
- Preserve multi-year FAOSTAT periods.
- Keep UNHCR origin and asylum geography distinct.
- Do not combine demographic totals with subgroup observations.
- Coverage measures data availability, not causal effects.

### Outputs

- Domain coverage
- Indicator and population-group coverage
- Temporal overlap by research question
- Research feasibility summary

No data is modified or persisted.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# ============================================================
# INDIVIDUAL COVERAGE
# ============================================================

from pyspark.sql import functions as F

# Research domains and their Gold sources.
# Only country-year compatible tables are included here.
DOMAINS = {
    "Fertility": "fact_fertility",
    "Conflict": "fact_conflict_country_year",
    "Internal displacement": "fact_internal_displacement_country_year",
    "Women's health": "fact_health",
    "Socioeconomic conditions": "fact_country_context",
    "Housing": "fact_housing",
    "Parent labour": "fact_parent_labour",
    "Child social protection": "fact_child_social_protection"
}

# Restrict the analytical sample to modern country-level entities.
# Historical countries and aggregates remain unchanged in Gold.
countries = (
    spark.table("dbo.dim_entity")
    .filter(
        (F.col("is_country_level") == True) &
        (F.col("is_aggregate") == False) &
        F.col("canonical_country_iso3").isNotNull()
    )
    .select("entity_key")
    .distinct()
)

coverage = []
domain_frames = {}

for domain, table in DOMAINS.items():

    df = spark.table(f"dbo.{table}").join(
        countries, "entity_key", "inner"
    )

    # Availability is assessed at country-year grain.
    cy = df.select("entity_key", "year_key").distinct()
    domain_frames[domain] = cy

    stats = df.agg(
        F.countDistinct("entity_key").alias("countries"),
        F.countDistinct("year_key").alias("years"),
        F.min("year_key").alias("first_year"),
        F.max("year_key").alias("last_year")
    ).first()

    coverage.append((
        domain,
        cy.count(),
        stats["countries"],
        stats["years"],
        stats["first_year"],
        stats["last_year"],
        df.select("indicator_key").distinct().count()
            if "indicator_key" in df.columns else None,
        df.select("population_group_key").distinct().count()
            if "population_group_key" in df.columns else None
    ))

coverage_df = spark.createDataFrame(
    coverage,
    """
    domain STRING,
    country_years LONG,
    countries LONG,
    years LONG,
    first_year INT,
    last_year INT,
    indicators LONG,
    population_groups LONG
    """
)

display(coverage_df.orderBy("domain"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# TEMPORAL COVERAGE
# ============================================================

LAGS = [0, 1, 3, 5]

# Predictor -> outcome relationships to evaluate.
# These represent research hypotheses, not causal conclusions.
RELATIONSHIPS = [
    ("Conflict", "Fertility"),
    ("Conflict", "Women's health"),
    ("Conflict", "Housing"),
    ("Internal displacement", "Fertility"),
    ("Internal displacement", "Women's health"),
    ("Internal displacement", "Housing"),
    ("Socioeconomic conditions", "Fertility"),
    ("Socioeconomic conditions", "Women's health"),
    ("Housing", "Fertility"),
    ("Women's health", "Fertility"),
    ("Parent labour", "Fertility"),
    ("Child social protection", "Fertility")
]

temporal_results = []

for predictor, outcome in RELATIONSHIPS:

    exposure = domain_frames[predictor]
    result = domain_frames[outcome]

    for lag in LAGS:

        # Match outcome year t with predictor year t-lag.
        shifted = exposure.select(
            "entity_key",
            (F.col("year_key") + lag).alias("year_key")
        )

        matched = result.join(
            shifted, ["entity_key", "year_key"], "inner"
        )

        stats = matched.agg(
            F.count("*").alias("country_years"),
            F.countDistinct("entity_key").alias("countries")
        ).first()

        temporal_results.append((
            predictor,
            outcome,
            lag,
            stats["country_years"],
            stats["countries"]
        ))

temporal_df = spark.createDataFrame(
    temporal_results,
    """
    predictor STRING,
    outcome STRING,
    lag_years INT,
    country_years LONG,
    countries LONG
    """
)

display(
    temporal_df.orderBy(
        "predictor", "outcome", "lag_years"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# RESEARCH FEASIBILITY
# ============================================================

readiness = (
    temporal_df
    .groupBy("predictor", "outcome")
    .agg(
        F.max("country_years").alias("max_country_years"),
        F.max("countries").alias("max_countries"),
        F.sort_array(
            F.collect_set(
                F.when(
                    F.col("country_years") > 0,
                    F.col("lag_years")
                )
            )
        ).alias("available_lags")
    )
    .withColumn(
        "status",
        F.when(
            F.col("max_country_years") > 0,
            "DATA_AVAILABLE"
        ).otherwise("NO_MATCH")
    )
)

display(
    readiness.orderBy(
        "predictor", "outcome"
    )
)

print("COVERAGE ANALYSIS COMPLETED")
print(f"Domains       : {len(DOMAINS)}")
print(f"Relationships : {len(RELATIONSHIPS)}")
print(f"Lags tested   : {LAGS}")
print("Gold modified : NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT ANALYTICAL COVERAGE
# ============================================================

# PURPOSE
# Preserve domain, temporal and research feasibility
# results for Semantic Model and Power BI.

# METHOD
# Export existing coverage DataFrames into one JSON file.

# RULES
# - No statistical recalculation.
# - No Gold modifications.
# - Preserve original coverage values.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "domain_coverage": coverage_df.toPandas(),
    "temporal_coverage": temporal_df.toPandas(),
    "research_readiness": readiness.toPandas()
}

for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty result: {name}"
    )

payload = {
    "research_domain": "DATA_COVERAGE",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "data_coverage.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

saved = json.loads(target.read_text(encoding="utf-8"))

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("DATA COVERAGE EXPORTED")
print(f"File             : {target.name}")
print(f"Domain coverage  : {len(OUTPUTS['domain_coverage'])}")
print(f"Temporal coverage: {len(OUTPUTS['temporal_coverage'])}")
print(f"Research readiness: {len(OUTPUTS['research_readiness'])}")
print(f"Total            : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
