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
## NB_ANL_HealthFertility

### Research objective

Investigate how destabilization relates to health outcomes
and how health conditions relate to fertility.

The broader research objective is to understand the conditions
affecting women's ability to have and raise children.

### Research questions

1. How is armed conflict associated with health outcomes?
2. How is internal displacement associated with health?
3. How are health indicators associated with fertility?
4. Do associations appear immediately or after several years?
5. Which health indicators could represent potential pathways
   between destabilization and reproductive outcomes?

### Data sources

- WHO: fact_health
- UCDP: fact_conflict_country_year
- IDMC: fact_internal_displacement_country_year
- World Bank: fact_fertility, fact_country_context
- Gold dimensions: entity, indicator, population group

### Analytical relationships

A. Conflict -> Health

B. Internal Displacement -> Health

C. Health -> Fertility

Health is an outcome in A and B, and a predictor in C.

### Methodology

1. Audit available WHO indicators and population groups.
2. Select one comparable demographic series per indicator.
3. Preserve each indicator's original definition and unit.
4. Evaluate concurrent and lagged associations.
5. Estimate country/year fixed-effects regressions.
6. Report sample sizes, coefficients and uncertainty.

### Temporal approach

Calendar lags: 0, 1, 3 and 5 years.

Fixed-effects models initially use lags 0 and 3
to avoid unnecessary model proliferation.

### Methodological safeguards

- Missing observations are not replaced with zero.
- Different WHO indicators are not combined.
- Demographic groups are not aggregated.
- Historical geography is preserved in Gold.
- Country-level analysis excludes aggregates.
- Health indicators are not automatically classified
  as direct measures of reproductive capacity.
- Correlations and regressions do not establish causality.
- Separate associations do not establish mediation.
- TFR is not a direct measure of fertility intentions.

### Visualization readiness

Results retain:

- Research relationship
- Indicator code and name
- Population group
- Measurement unit
- Calendar lag
- Sample size and countries
- Statistical estimates
- Model specification

Results remain in memory until the reporting data
structure is finalized.

### Output

Read-only analytical DataFrames suitable for subsequent
research synthesis and Power BI preparation.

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
# WHO COVERAGE & ANALYTICAL DATA
# ============================================================

# PURPOSE
# Identify available WHO indicators and prepare comparable
# country-year observations for statistical analysis.

# METHOD
# 1. Restrict geography to canonical modern countries.
# 2. Inspect indicator and demographic coverage.
# 3. Select one population group per indicator.
# 4. Load conflict, displacement, fertility and GDP.

# RULES
# - Preserve original indicator definitions and units.
# - Never combine different demographic groups.
# - Never replace missing values with zero.
# - Read Gold only; do not persist new tables.

from pyspark.sql import functions as F
import pandas as pd
import numpy as np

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

# Use canonical indicator unit from dim_indicator.
# Avoid duplicate unit columns after joining fact_health.
indicators = spark.table("dbo.dim_indicator").select(
    "indicator_key",
    "indicator_code",
    "indicator_name",
    F.col("unit").alias("indicator_unit")
)

groups = spark.table("dbo.dim_population_group").select(
    "population_group_key", "sex", "is_total_group"
)

health = (
    spark.table("dbo.fact_health")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .join(groups, "population_group_key")
    .select(
        "entity_key", "year_key",
        "indicator_key", "indicator_code",
        "indicator_name", 
        F.coalesce(
            F.col("indicator_unit"),
            F.col("unit")
            ).alias("unit"),
        "population_group_key", "sex", "is_total_group",
        F.col("value").cast("double").alias("health_value")
    )
)

# Count observations by indicator and population group.
# Prefer a total demographic group when available;
# otherwise use the most complete group without aggregation.
coverage = (
    health.groupBy(
        "indicator_key", "indicator_code", "indicator_name",
        "unit", "population_group_key", "sex", "is_total_group"
    )
    .agg(
        F.count("health_value").alias("observations"),
        F.countDistinct("entity_key").alias("countries"),
        F.min("year_key").alias("first_year"),
        F.max("year_key").alias("last_year")
    )
    .toPandas()
)

# Prefer female-specific observations for women's health.
# Keep child mortality in its appropriate demographic category.

coverage["female_priority"] = (
    (coverage["sex"] == "FEMALE") &
    (~coverage["indicator_code"].isin([
        "UNDER_FIVE_MORTALITY",
        "NEONATAL_MORTALITY"
    ]))
).astype(int)

coverage["total_priority"] = (
    coverage["is_total_group"].fillna(False).astype(int)
)

selected = (
    coverage.sort_values(
        ["indicator_key", "female_priority", "total_priority",
        "observations", "population_group_key"],
        ascending=[True, False, False, False, True]
    )
    .drop_duplicates("indicator_key")
    .copy()
)

if selected.empty:
    raise ValueError("No WHO indicator observations available.")

display(selected[
    ["indicator_code", "indicator_name", "sex",
     "population_group_key", "unit",
     "observations", "countries", "first_year", "last_year"]
].sort_values("indicator_code"))

# Filter WHO observations to the selected demographic series.
selected_keys = spark.createDataFrame(
    selected[["indicator_key", "population_group_key"]]
)

health = (
    health.join(
        selected_keys,
        ["indicator_key", "population_group_key"]
    )
    .select(
        "entity_key", "year_key", "indicator_key",
        "indicator_code", "indicator_name", "unit",
        "population_group_key", "sex", "health_value"
    )
)

assert (
    health.groupBy("entity_key", "year_key", "indicator_key")
    .count().filter("count > 1").count() == 0
), "Duplicate WHO analytical grain"

# Independent source frames.
# Do not require all domains to overlap simultaneously.
health_pd = health.toPandas()

fertility_pd = (
    spark.table("dbo.fact_fertility")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("value").cast("double").alias("fertility_rate")
    )
    .toPandas()
)

conflict_pd = (
    spark.table("dbo.fact_conflict_country_year")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("deaths_best").cast("double").alias("conflict_fatalities")
    )
    .toPandas()
)

displacement_pd = (
    spark.table("dbo.fact_internal_displacement_country_year")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("conflict_new_displacements")
         .cast("double").alias("conflict_new_displacements")
    )
    .toPandas()
)

gdp_key = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("indicator_code") == "NY.GDP.PCAP.CD")
    .select("indicator_key")
)

gdp_pd = (
    spark.table("dbo.fact_country_context")
    .join(gdp_key, "indicator_key")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("value").cast("double").alias("gdp_per_capita")
    )
    .toPandas()
)

print("WHO ANALYTICAL COVERAGE")
print(f"Indicators   : {len(selected)}")
print(f"Observations : {len(health_pd):,}")
print(f"Countries    : {health_pd.entity_key.nunique()}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# HEALTH CORRELATIONS & TEMPORAL RELATIONSHIPS
# ============================================================

# PURPOSE
# Evaluate concurrent and delayed relationships between:
# - Conflict and health
# - Internal displacement and health
# - Health and fertility

# METHOD
# Match exposure at year t-lag with outcome at year t.
# Calculate Pearson and Spearman correlations separately
# for every WHO indicator.

# SAFEGUARDS
# - Each relationship uses its own available sample.
# - Missing exposure is not interpreted as zero.
# - Different WHO indicators are never pooled.
# - Results are descriptive, not causal.

from scipy.stats import pearsonr, spearmanr

LAGS = [0, 1, 3, 5]

RELATIONSHIPS = [
    ("Conflict -> Health", conflict_pd, "conflict_fatalities",
     "health_value", True),

    ("Displacement -> Health", displacement_pd,
     "conflict_new_displacements", "health_value", True),

    ("Health -> Fertility", None, "health_value",
     "fertility_rate", False)
]

# Exact calendar-year matching.
# GDP is attached at the outcome year for subsequent models.
def make_sample(health_data, relationship, source, predictor,
                outcome, log_transform, lag):

    if relationship == "Health -> Fertility":
        exposure = health_data[
            ["entity_key", "year_key", "health_value"]
        ].copy()
        outcomes = fertility_pd.copy()
    else:
        exposure = source[
            ["entity_key", "year_key", predictor]
        ].copy()
        outcomes = health_data[
            ["entity_key", "year_key", "health_value"]
        ].copy()

    exposure["year_key"] += lag

    sample = outcomes.merge(
        exposure,
        on=["entity_key", "year_key"],
        how="inner",
        validate="one_to_one"
    )

    sample = sample.replace([np.inf, -np.inf], np.nan)
    sample = sample.dropna(subset=[predictor, outcome])

    if log_transform:
        sample = sample[sample[predictor] >= 0].copy()

    return sample

correlation_rows = []

for indicator_key, health_data in health_pd.groupby("indicator_key"):

    metadata = health_data.iloc[0]

    for relationship, source, predictor, outcome, log_x in RELATIONSHIPS:

        for lag in LAGS:

            sample = make_sample(
                health_data, relationship, source,
                predictor, outcome, log_x, lag
            )

            if len(sample) < 30:
                continue

            x = (
                np.log1p(sample[predictor])
                if log_x else sample[predictor]
            )
            y = sample[outcome]

            if x.nunique() < 2 or y.nunique() < 2:
                continue

            correlation_rows.append({
                "indicator_code": metadata["indicator_code"],
                "indicator_name": metadata["indicator_name"],
                "unit": metadata["unit"],
                "population_group_key": metadata["population_group_key"],
                "relationship": relationship,
                "lag_years": lag,
                "observations": len(sample),
                "countries": sample.entity_key.nunique(),
                "pearson_r": pearsonr(x, y).statistic,
                "spearman_r": spearmanr(x, y).statistic
            })

correlations = pd.DataFrame(correlation_rows)

if correlations.empty:
    print("No eligible correlation samples.")
else:
    display(
        correlations.sort_values(
            ["relationship", "indicator_code", "lag_years"]
        ).round(4)
    )

print("HEALTH CORRELATIONS COMPLETED")
print(f"Relationships tested: {len(RELATIONSHIPS)}")
print(f"Lags: {LAGS}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# HEALTH FIXED-EFFECTS REGRESSION
# ============================================================

# PURPOSE
# Estimate within-country associations involving health,
# conflict, displacement and fertility.

# METHOD
# - Separate models for each WHO indicator.
# - Country and year fixed effects.
# - GDP per capita as an economic control.
# - Country-clustered standard errors.
# - Initial regression lags: 0 and 3 years.

# SAFEGUARDS
# - No demographic or indicator pooling.
# - No missing-value imputation.
# - No causal or mediation interpretation.
# - Preserve model metadata for future Power BI reporting.

import statsmodels.formula.api as smf

MODEL_LAGS = [0, 3]
model_rows = []

for indicator_key, health_data in health_pd.groupby("indicator_key"):

    metadata = health_data.iloc[0]

    for relationship, source, predictor, outcome, log_x in RELATIONSHIPS:

        for lag in MODEL_LAGS:

            sample = make_sample(
                health_data, relationship, source,
                predictor, outcome, log_x, lag
            )

            sample = sample.merge(
                gdp_pd,
                on=["entity_key", "year_key"],
                how="left",
                validate="many_to_one"
            )

            sample = (
                sample.replace([np.inf, -np.inf], np.nan)
                .dropna(subset=["gdp_per_capita"])
                .query("gdp_per_capita > 0")
                .copy()
            )

            counts = sample.groupby("entity_key")[
                "year_key"
            ].transform("count")

            sample = sample[counts >= 2].copy()

            if (
                len(sample) < 50 or
                sample.entity_key.nunique() < 5 or
                sample[predictor].nunique() < 2
            ):
                continue

            sample["x"] = (
                np.log1p(sample[predictor])
                if log_x else sample[predictor]
            )
            sample["log_gdp"] = np.log(sample["gdp_per_capita"])

            try:
                model = smf.ols(
                    f"{outcome} ~ x + log_gdp "
                    "+ C(entity_key) + C(year_key)",
                    data=sample
                ).fit(
                    cov_type="cluster",
                    cov_kwds={"groups": sample["entity_key"]}
                )

                model_rows.append({
                    "research_domain": "HEALTH",
                    "indicator_code": metadata["indicator_code"],
                    "indicator_name": metadata["indicator_name"],
                    "unit": metadata["unit"],
                    "population_group_key": metadata["population_group_key"],
                    "relationship": relationship,
                    "outcome": outcome,
                    "predictor": predictor,
                    "lag_years": lag,
                    "model_type": "COUNTRY_YEAR_FE",
                    "controls": "GDP_PER_CAPITA",
                    "observations": int(model.nobs),
                    "countries": sample.entity_key.nunique(),
                    "coefficient": model.params["x"],
                    "std_error": model.bse["x"],
                    "p_value": model.pvalues["x"],
                    "r_squared": model.rsquared
                })

            except (ValueError, np.linalg.LinAlgError) as e:
                print(
                    f"Skipped {metadata['indicator_code']} | "
                    f"{relationship} | lag {lag}: {e}"
                )

regression_results = pd.DataFrame(model_rows)

if regression_results.empty:
    print("No eligible regression models.")
else:
    display(
        regression_results.sort_values(
            ["relationship", "indicator_code", "lag_years"]
        ).round(4)
    )

print("HEALTH REGRESSION COMPLETED")
print(f"Models estimated: {len(model_rows)}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# FEMALE-SPECIFIC HEALTH COVERAGE
# ============================================================

# PURPOSE
# Identify WHO indicators with female-specific observations
# and assess their suitability for women's health analysis.

# METHOD
# 1. Read all WHO demographic groups from Gold.
# 2. Compare FEMALE and TOTAL coverage by indicator.
# 3. Count observations, countries and years.
# 4. Identify indicators suitable for female-specific analysis.

# SAFEGUARDS
# - Do not combine FEMALE and TOTAL observations.
# - Do not change existing analytical samples.
# - Do not infer reproductive capacity from general indicators.
# - No Gold data is modified.

from pyspark.sql import functions as F

female_coverage = (
    spark.table("dbo.fact_health")
    .join(countries, "entity_key")
    .join(
        spark.table("dbo.dim_indicator").select(
            "indicator_key", "indicator_code", "indicator_name"
        ),
        "indicator_key"
    )
    .join(
        spark.table("dbo.dim_population_group").select(
            "population_group_key", "sex", "is_total_group"
        ),
        "population_group_key"
    )
    .filter(F.col("sex").isin("FEMALE", "TOTAL"))
    .groupBy(
        "indicator_code",
        "indicator_name",
        "sex"
    )
    .agg(
        F.count("value").alias("observations"),
        F.countDistinct("entity_key").alias("countries"),
        F.countDistinct("year_key").alias("years"),
        F.min("year_key").alias("first_year"),
        F.max("year_key").alias("last_year")
    )
)

display(
    female_coverage.orderBy(
        "indicator_code", "sex"
    )
)

# Summarize which indicators contain female-specific data.
female_summary = (
    female_coverage.groupBy(
        "indicator_code", "indicator_name"
    )
    .agg(
        F.max(
            F.when(F.col("sex") == "FEMALE",
                   F.col("observations")).otherwise(0)
        ).alias("female_observations"),

        F.max(
            F.when(F.col("sex") == "TOTAL",
                   F.col("observations")).otherwise(0)
        ).alias("total_observations")
    )
    .withColumn(
        "female_available",
        F.col("female_observations") > 0
    )
)

display(
    female_summary.orderBy(
        F.desc("female_available"),
        "indicator_code"
    )
)

print("FEMALE-SPECIFIC COVERAGE COMPLETED")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT HEALTH & FERTILITY RESULTS
# ============================================================

# PURPOSE
# Preserve health research results and demographic coverage
# for future Semantic Model and Power BI.

# METHOD
# Export completed pandas DataFrames into one JSON file.

# RULES
# - No statistical recalculation.
# - Preserve indicator and population-group metadata.
# - Do not modify Gold tables.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "indicator_coverage": selected,
    "correlations": correlations,
    "regressions": regression_results,
    "female_coverage": female_summary.toPandas()
}

for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty result: {name}"
    )

payload = {
    "research_domain": "HEALTH",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "health.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

saved = json.loads(target.read_text(encoding="utf-8"))

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("HEALTH RESULTS EXPORTED")
print(f"File             : {target.name}")
print(f"Indicator coverage: {len(selected)}")
print(f"Correlations     : {len(correlations)}")
print(f"Regressions      : {len(regression_results)}")
print(f"Female coverage  : {len(female_summary.toPandas())}")
print(f"Total            : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
