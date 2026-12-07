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
## NB_ANL_LivingConditionsFertility

### Research objective

Investigate how conflict and forced displacement relate to
living conditions, and how these conditions relate to fertility.

The broader objective is to understand socioeconomic and
environmental constraints affecting women's ability to have
and raise children.

### Research questions

1. How is conflict associated with economic and housing conditions?
2. How is internal displacement associated with living conditions?
3. How are economic instability, housing and food insecurity
   associated with fertility?
4. Do these relationships appear immediately or with delays?
5. Could living conditions represent potential pathways between
   destabilization and reproductive outcomes?

### Data sources

World Bank:
- fact_country_context
- fact_fertility

UCDP:
- fact_conflict_country_year

IDMC:
- fact_internal_displacement_country_year

UN-Habitat:
- fact_housing

FAOSTAT:
- fact_food_security

Gold dimensions:
- dim_entity
- dim_indicator

### Analytical relationships

A. Destabilization -> Living Conditions

   Predictors:
   - Conflict fatalities
   - Conflict-related new internal displacements

   Outcomes:
   - Economic conditions
   - Housing conditions

B. Living Conditions -> Fertility

   Predictors:
   - GDP per capita
   - Inflation
   - Unemployment
   - Housing conditions
   - Food security

   Outcome:
   - Total fertility rate

### Methods

1. Audit individual indicator coverage.
2. Preserve source-specific measurement definitions.
3. Evaluate concurrent and lagged correlations.
4. Estimate country/year fixed-effects regressions.
5. Report sample sizes, coefficients and uncertainty.

### Temporal approach

Correlations:
- 0, 1, 3 and 5 calendar years

Regression:
- 0 and 3 calendar years

FAOSTAT:
- Preserve multi-year source periods.
- Use period-end alignment only as an exploratory comparison.
- Do not treat multi-year values as annual measurements.

### Methodological safeguards

- Missing observations remain missing.
- No automatic zero-imputation.
- No mixing of country and regional aggregates.
- No automatic historical-country mapping.
- Housing affordability thresholds remain distinct.
- Food security population groups remain distinct.
- Different indicators are never averaged together.
- Associations do not establish causality or mediation.
- Fertility rates do not directly measure fertility intentions.

### Visualization readiness

Results retain:

- Research domain and relationship
- Source system
- Indicator code and name
- Measurement unit
- Population group or housing threshold
- Temporal alignment
- Lag years
- Observations and countries
- Model specification
- Coefficients and statistical uncertainty

### Output

In-memory analytical DataFrames:

- coverage_results
- correlations
- regression_results

No Gold data is modified.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# ============================================================
# LIVING CONDITIONS COVERAGE & DATA PREPARATION
# ============================================================

# PURPOSE
# Prepare existing Gold indicators for analysis of economic,
# housing and food-security conditions.

# METHOD
# - Keep each indicator as a separate analytical series.
# - Preserve housing thresholds and FAOSTAT periods.
# - Use canonical modern country-level geography.
# - Prepare fertility, conflict and displacement separately.

# RULES
# - No source observations are modified.
# - No artificial annual FAOSTAT observations.
# - No mixing of different measurement units.
# - No replacement of missing values with zero.

from pyspark.sql import functions as F
import pandas as pd
import numpy as np

# 1. Canonical country-level geography.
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

indicators = spark.table("dbo.dim_indicator").select(
    "indicator_key",
    "indicator_code",
    "indicator_name",
    F.col("unit").alias("indicator_unit")
)

series = []

# 2. World Bank: keep all existing context indicators separate.
wb = (
    spark.table("dbo.fact_country_context")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .select(
        "entity_key", "year_key",
        "indicator_code", "indicator_name",
        F.col("value").cast("double").alias("value"),
        F.col("indicator_unit").alias("unit"),
    )
    .toPandas()
)

wb["source_system"] = "WORLD_BANK"
wb["domain"] = "SOCIOECONOMIC"
wb["series_detail"] = "TOTAL"
wb["temporal_alignment"] = "ANNUAL"
series.append(wb)

# 3. UN-Habitat: preserve indicator and affordability threshold.
housing = (
    spark.table("dbo.fact_housing")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .select(
        "entity_key", "year_key",
        "indicator_code", "indicator_name",
        "affordability_threshold_pct",
        F.col("value_pct").cast("double").alias("value"),
        F.col("indicator_unit").alias("unit"),
    )
    .toPandas()
)

housing["source_system"] = "UN_HABITAT"
housing["domain"] = "HOUSING"
housing["series_detail"] = housing[
    "affordability_threshold_pct"
].apply(
    lambda x: f"THRESHOLD_{x:g}"
    if pd.notna(x) else "NOT_APPLICABLE"
)
housing["temporal_alignment"] = "ANNUAL"
series.append(housing)

# 4. FAOSTAT: retain original multi-year period.
# Period-end alignment is explicitly labelled as exploratory.
food = (
    spark.table("dbo.fact_food_security")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .select(
        "entity_key",
        "period", "period_start", "period_end",
        "indicator_code", "indicator_name",
        "population_group",
        F.col("value").cast("double").alias("value"),
        F.col("indicator_unit").alias("unit"),
    )
    .toPandas()
)

food["year_key"] = pd.to_numeric(
    food["period_end"], errors="coerce"
)

food["source_system"] = "FAOSTAT"
food["domain"] = "FOOD_SECURITY"
food["series_detail"] = food["population_group"].astype(str)
food["temporal_alignment"] = "PERIOD_END_PROXY"
series.append(food)

# 5. Preserve units for subsequent statistical interpretation
# and future Power BI semantic model.
KEEP = [
    "entity_key",
    "year_key",
    "indicator_code",
    "indicator_name",
    "unit",
    "value",
    "source_system",
    "domain",
    "series_detail",
    "temporal_alignment"
]

conditions = pd.concat(
    [x[KEEP] for x in series],
    ignore_index=True
)

conditions = conditions.replace(
    [np.inf, -np.inf], np.nan
)

conditions["year_key"] = pd.to_numeric(
    conditions["year_key"], errors="coerce"
)

# Preserve distinct indicator, population and threshold series.
SERIES_KEYS = [
    "entity_key", "year_key", "indicator_code",
    "source_system", "series_detail"
]

assert not conditions.duplicated(SERIES_KEYS).any(), (
    "Duplicate analytical series. Inspect source grain."
)

# 6. Independent outcome and destabilization datasets.
fertility = (
    spark.table("dbo.fact_fertility")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("value").cast("double").alias("fertility_rate")
    )
    .toPandas()
)

conflict = (
    spark.table("dbo.fact_conflict_country_year")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("deaths_best").cast("double").alias("conflict_fatalities")
    )
    .toPandas()
)

displacement = (
    spark.table("dbo.fact_internal_displacement_country_year")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("conflict_new_displacements")
         .cast("double").alias("conflict_new_displacements")
    )
    .toPandas()
)

# GDP control for regression.
gdp = wb.loc[
    wb["indicator_code"] == "NY.GDP.PCAP.CD",
    ["entity_key", "year_key", "value"]
].rename(columns={"value": "gdp_per_capita"})

assert not gdp.duplicated(["entity_key", "year_key"]).any()

# 7. Coverage results for future reporting.
coverage_results = (
    conditions.groupby(
        ["source_system", "domain", "indicator_code",
         "indicator_name", "unit", "series_detail", "temporal_alignment"],
        dropna=False
    )
    .agg(
        observations=("value", "count"),
        countries=("entity_key", "nunique"),
        first_year=("year_key", "min"),
        last_year=("year_key", "max")
    )
    .reset_index()
)

display(coverage_results)

print("LIVING CONDITIONS DATA READY")
print(f"Indicators : {conditions.indicator_code.nunique()}")
print(f"Series     : {len(coverage_results)}")
print(f"Countries  : {conditions.entity_key.nunique()}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CORRELATIONS & TEMPORAL RELATIONSHIPS
# ============================================================

# PURPOSE
# Explore concurrent and delayed associations between
# destabilization, living conditions and fertility.

# METHOD
# - Match predictor year t-lag with outcome year t.
# - Calculate Pearson and Spearman correlations.
# - Analyze each indicator and series separately.

# SAFEGUARDS
# - No pooling of incompatible indicators.
# - No zero-imputation.
# - FAOSTAT period-end alignment remains exploratory.
# - Correlations do not establish causality.

from scipy.stats import pearsonr, spearmanr

LAGS = [0, 1, 3, 5]

EXPOSURES = {
    "CONFLICT": (conflict, "conflict_fatalities"),
    "DISPLACEMENT": (
        displacement, "conflict_new_displacements"
    )
}

# Reusable calendar-year matching.
def match_years(outcomes, exposure, x_col, y_col, lag):

    shifted = exposure[
        ["entity_key", "year_key", x_col]
    ].copy()

    shifted["year_key"] += lag

    sample = outcomes.merge(
        shifted,
        on=["entity_key", "year_key"],
        how="inner",
        validate="one_to_one"
    )

    return (
        sample.replace([np.inf, -np.inf], np.nan)
        .dropna(subset=[x_col, y_col])
    )


correlation_rows = []

for keys, data in conditions.groupby(
    ["source_system", "indicator_code", "series_detail"],
    dropna=False
):

    source, code, detail = keys
    metadata = data.iloc[0]

    # One indicator series at a time.
    values = data[
        ["entity_key", "year_key", "value"]
    ].dropna()

    relationships = [
        (
            "LIVING_CONDITIONS_TO_FERTILITY",
            fertility,
            values,
            "value",
            "fertility_rate",
            False
        )
    ]

    # FAOSTAT periods are not treated as annual health/economic
    # outcomes of conflict in this initial screening.
    if source != "FAOSTAT":
        for label, (exposure, measure) in EXPOSURES.items():
            relationships.append((
                f"{label}_TO_LIVING_CONDITIONS",
                values,
                exposure,
                measure,
                "value",
                True
            ))

    for relationship, outcomes, exposure, x_col, y_col, log_x in relationships:

        for lag in LAGS:

            sample = match_years(
                outcomes, exposure, x_col, y_col, lag
            )

            if log_x:
                sample = sample[sample[x_col] >= 0]

            if len(sample) < 30:
                continue

            x = (
                np.log1p(sample[x_col])
                if log_x else sample[x_col]
            )
            y = sample[y_col]

            if x.nunique() < 2 or y.nunique() < 2:
                continue

            correlation_rows.append({
                "research_domain": "LIVING_CONDITIONS",
                "source_system": source,
                "indicator_code": code,
                "indicator_name": metadata["indicator_name"],
                "series_detail": detail,
                "temporal_alignment": metadata["temporal_alignment"],
                "relationship": relationship,
                "lag_years": lag,
                "unit": metadata["unit"],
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

print("LIVING CONDITIONS CORRELATIONS COMPLETED")
print(f"Results: {len(correlations)}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# LIVING CONDITIONS FIXED-EFFECTS REGRESSION
# ============================================================

# PURPOSE
# Estimate within-country associations between:
# - Destabilization and living conditions
# - Living conditions and fertility

# METHOD
# - Separate models for each indicator and series.
# - Country/year fixed effects.
# - GDP control when appropriate.
# - Country-clustered standard errors.

# SAFEGUARDS
# - FAOSTAT multi-year periods excluded from annual FE models.
# - GDP is never used as its own control.
# - No mixing of housing thresholds.
# - No causal or mediation claims.
# - Preserve model metadata for future Power BI reporting.

import statsmodels.formula.api as smf

MODEL_LAGS = [0, 3]
model_rows = []

for keys, data in conditions.groupby(
    ["source_system", "indicator_code", "series_detail"],
    dropna=False
):

    source, code, detail = keys

    # Multi-year FAOSTAT values are not annual panel observations.
    if source == "FAOSTAT":
        continue

    metadata = data.iloc[0]

    values = data[
        ["entity_key", "year_key", "value"]
    ].dropna()

    relationships = [
        (
            "LIVING_CONDITIONS_TO_FERTILITY",
            fertility,
            values,
            "value",
            "fertility_rate",
            False
        )
    ]

    for label, (exposure, measure) in EXPOSURES.items():
        relationships.append((
            f"{label}_TO_LIVING_CONDITIONS",
            values,
            exposure,
            measure,
            "value",
            True
        ))

    for relationship, outcomes, exposure, x_col, y_col, log_x in relationships:

        for lag in MODEL_LAGS:

            sample = match_years(
                outcomes, exposure, x_col, y_col, lag
            )

            if log_x:
                sample = sample[sample[x_col] >= 0]

            # GDP control is omitted when GDP itself is studied.
            use_gdp = code != "NY.GDP.PCAP.CD"

            if use_gdp:
                sample = sample.merge(
                    gdp,
                    on=["entity_key", "year_key"],
                    how="left",
                    validate="many_to_one"
                )

            sample = sample.replace(
                [np.inf, -np.inf], np.nan
            )

            required = [x_col, y_col]

            if use_gdp:
                required.append("gdp_per_capita")

            sample = sample.dropna(subset=required).copy()

            if use_gdp:
                sample = sample[
                    sample["gdp_per_capita"] > 0
                ].copy()

            # Require repeated observations within countries.
            counts = sample.groupby("entity_key")[
                "year_key"
            ].transform("count")

            sample = sample[counts >= 2].copy()

            if (
                len(sample) < 50 or
                sample.entity_key.nunique() < 5 or
                sample[x_col].nunique() < 2
            ):
                continue

            sample["x"] = (
                np.log1p(sample[x_col])
                if log_x else sample[x_col]
            )

            formula = (
                f"{y_col} ~ x + C(entity_key) + C(year_key)"
            )

            if use_gdp:
                sample["log_gdp"] = np.log(
                    sample["gdp_per_capita"]
                )
                formula += " + log_gdp"

            try:
                model = smf.ols(
                    formula,
                    data=sample
                ).fit(
                    cov_type="cluster",
                    cov_kwds={"groups": sample["entity_key"]}
                )

                model_rows.append({
                    "research_domain": "LIVING_CONDITIONS",
                    "source_system": source,
                    "indicator_code": code,
                    "indicator_name": metadata["indicator_name"],
                    "series_detail": detail,
                    "temporal_alignment": metadata["temporal_alignment"],
                    "relationship": relationship,
                    "unit": metadata["unit"],
                    "outcome": y_col,
                    "predictor": x_col,
                    "lag_years": lag,
                    "model_type": "COUNTRY_YEAR_FE",
                    "controls": (
                        "GDP_PER_CAPITA" if use_gdp else "NONE"
                    ),
                    "observations": int(model.nobs),
                    "countries": sample.entity_key.nunique(),
                    "coefficient": model.params["x"],
                    "std_error": model.bse["x"],
                    "p_value": model.pvalues["x"],
                    "r_squared": model.rsquared
                })

            except (ValueError, np.linalg.LinAlgError) as e:
                print(
                    f"Skipped {code} | {relationship} | "
                    f"lag {lag}: {e}"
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

print("LIVING CONDITIONS REGRESSION COMPLETED")
print(f"Models estimated: {len(model_rows)}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT LIVING CONDITIONS RESULTS
# ============================================================

# PURPOSE
# Preserve living conditions coverage, correlations and
# regression results for Semantic Model and Power BI.

# METHOD
# Export completed pandas DataFrames into one JSON file.

# SAFEGUARDS
# - Preserve indicator units and temporal alignment.
# - No statistical recalculation.
# - No Gold modifications.
# - Validate exported row counts.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "coverage": coverage_results,
    "correlations": correlations,
    "regressions": regression_results
}

for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty result: {name}"
    )

payload = {
    "research_domain": "LIVING_CONDITIONS",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "living_conditions.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

saved = json.loads(target.read_text(encoding="utf-8"))

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("LIVING CONDITIONS RESULTS EXPORTED")
print(f"File         : {target.name}")
print(f"Coverage     : {len(coverage_results)}")
print(f"Correlations : {len(correlations)}")
print(f"Regressions  : {len(regression_results)}")
print(f"Total        : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
