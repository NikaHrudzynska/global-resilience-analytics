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
## NB_ANL_DisplacementFertility

### Research objective

Investigate how forced displacement relates to fertility
outcomes, including immediate and delayed associations.

### Research questions

1. How is internal displacement associated with fertility?
2. Do conflict- and disaster-related displacement differ?
3. How does international displacement relate to fertility
   in countries of origin and asylum?
4. Are associations visible after 1, 3 or 5 years?
5. Could displacement contribute to fertility postponement
   through changes in living conditions and family stability?

### Data sources

- IDMC: fact_internal_displacement_country_year
- UNHCR: fact_forced_displacement_corridor
- World Bank: fact_fertility, fact_country_context
- Geography: dim_entity
- Indicators: dim_indicator

### Analytical unit

Country-year.

### Measures

Internal displacement:
- Conflict IDP stock
- Conflict new displacements
- Disaster IDP stock
- Disaster new displacements

International displacement:
- Refugees by country of origin
- Refugees by country of asylum
- Asylum seekers by country of origin
- Asylum seekers by country of asylum

Outcome:
- Total fertility rate

Controls:
- GDP per capita
- Population

### Methodology

1. Preserve the distinction between displacement stocks and flows.
2. Aggregate UNHCR corridors separately by origin and asylum.
3. Construct country-year analytical samples.
4. Examine concurrent and lagged associations.
5. Estimate country and year fixed-effects models.

### Safeguards

- Missing observations are not converted to zero.
- Internal and international displacement remain separate.
- Origin and asylum populations are not combined.
- Refugees and asylum seekers remain separate categories.
- Displacement counts do not necessarily represent unique people.
- Historical geography is not automatically remapped.
- TFR does not directly measure fertility intentions.
- Statistical associations do not establish causality.

### Output

Read-only analytical results.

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
# DISPLACEMENT-FERTILITY ANALYTICAL SAMPLE
# ============================================================

# PURPOSE
# Build country-year samples linking fertility with internal
# and international forced displacement.

# METHOD
# Read existing Gold facts and aggregate UNHCR corridors
# separately by origin and asylum geography.

# RULES
# - Preserve NULLs.
# - Keep stock and flow measures separate.
# - Do not combine origin and asylum populations.
# - Do not modify Gold.

from pyspark.sql import functions as F
import pandas as pd
import numpy as np

# Canonical modern country-level entities.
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

fertility = (
    spark.table("dbo.fact_fertility")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("value").cast("double").alias("fertility_rate")
    )
)

# IDMC: retain all four distinct measures.
idmc = spark.table(
    "dbo.fact_internal_displacement_country_year"
).select(
    "entity_key", "year_key",
    "conflict_idp_stock",
    "conflict_new_displacements",
    "disaster_idp_stock",
    "disaster_new_displacements"
)

# UNHCR: aggregate corridors by geographic perspective.
# SUM ignores NULL values; all-NULL groups remain NULL.
unhcr = spark.table("dbo.fact_forced_displacement_corridor")

def aggregate_unhcr(key, prefix):
    return (
        unhcr.filter(F.col(key).isNotNull())
        .groupBy(
            F.col(key).alias("entity_key"),
            "year_key"
        )
        .agg(
            F.sum("refugees").alias(f"{prefix}_refugees"),
            F.sum("asylum_seekers").alias(f"{prefix}_asylum_seekers")
        )
    )

origin = aggregate_unhcr("origin_entity_key", "origin")
asylum = aggregate_unhcr("asylum_entity_key", "asylum")

# World Bank controls: use registered indicator keys.
codes = {
    "NY.GDP.PCAP.CD": "gdp_per_capita",
    "SP.POP.TOTL": "population"
}

indicators = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("indicator_code").isin(list(codes)))
    .select("indicator_key", "indicator_code")
)

context = (
    spark.table("dbo.fact_country_context")
    .join(indicators, "indicator_key")
    .groupBy("entity_key", "year_key")
    .pivot("indicator_code", list(codes))
    .agg(F.first("value"))
)

for code, name in codes.items():
    context = context.withColumnRenamed(code, name)

# Preserve fertility observations even when displacement is missing.
base = fertility

for source in [idmc, origin, asylum, context]:
    base = base.join(source, ["entity_key", "year_key"], "left")

assert (
    base.groupBy("entity_key", "year_key")
    .count().filter("count > 1").count() == 0
), "Duplicate country-year combinations"

df = base.toPandas()

print("DISPLACEMENT-FERTILITY SAMPLE")
print(f"Country-years : {len(df):,}")
print(f"Countries     : {df.entity_key.nunique()}")
print(f"Years         : {df.year_key.min()}–{df.year_key.max()}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# DISPLACEMENT & FERTILITY CORRELATIONS
# ============================================================

# PURPOSE
# Compare concurrent and delayed displacement-fertility
# associations using available country-year observations.

# METHOD
# Match outcome year t with displacement at t-lag.
# Calculate Pearson and Spearman correlations.

# LIMITATIONS
# - Correlations are descriptive, not causal.
# - Each measure and lag may have a different sample.
# - Missing displacement observations remain missing.

from scipy.stats import pearsonr, spearmanr

MEASURES = [
    "conflict_idp_stock",
    "conflict_new_displacements",
    "disaster_idp_stock",
    "disaster_new_displacements",
    "origin_refugees",
    "asylum_refugees",
    "origin_asylum_seekers",
    "asylum_asylum_seekers"
]

LAGS = [0, 1, 3, 5]

outcome = df[
    ["entity_key", "year_key", "fertility_rate"]
].copy()

results = []

for measure in MEASURES:

    exposure = df[
        ["entity_key", "year_key", measure]
    ].copy()

    for lag in LAGS:

        shifted = exposure.copy()
        shifted["year_key"] += lag

        sample = outcome.merge(
            shifted,
            on=["entity_key", "year_key"],
            how="inner",
            validate="one_to_one"
        ).replace([np.inf, -np.inf], np.nan).dropna()

        sample = sample[sample[measure] >= 0]

        if len(sample) < 3:
            continue

        x = np.log1p(sample[measure])
        y = sample["fertility_rate"]

        if x.nunique() < 2 or y.nunique() < 2:
            continue

        results.append({
            "measure": measure,
            "lag": lag,
            "observations": len(sample),
            "countries": sample.entity_key.nunique(),
            "pearson_r": pearsonr(x, y).statistic,
            "spearman_r": spearmanr(x, y).statistic
        })

correlations = pd.DataFrame(results)

if correlations.empty:
    print("No valid correlation samples.")
else:
    display(
        correlations.sort_values(["measure", "lag"]).round(4)
    )

print("DISPLACEMENT CORRELATIONS COMPLETED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# DISPLACEMENT-FERTILITY PANEL REGRESSION
# ============================================================

# PURPOSE
# Estimate within-country displacement-fertility associations
# using country and year fixed effects.

# METHOD
# - Separate model for each displacement measure and lag.
# - GDP per capita as a socioeconomic control.
# - Country-clustered standard errors.

# SAFEGUARDS
# - No missing-value imputation.
# - No mixing of stocks, flows or geographic perspectives.
# - No causal interpretation.
# - Gold tables remain unchanged.

import statsmodels.formula.api as smf

models = []

controls = df[
    ["entity_key", "year_key",
     "fertility_rate", "gdp_per_capita"]
].copy()

for measure in MEASURES:

    exposure = df[
        ["entity_key", "year_key", measure]
    ].copy()

    for lag in LAGS:

        shifted = exposure.copy()
        shifted["year_key"] += lag

        sample = controls.merge(
            shifted,
            on=["entity_key", "year_key"],
            how="inner",
            validate="one_to_one"
        ).replace([np.inf, -np.inf], np.nan).dropna()

        sample = sample[
            (sample[measure] >= 0) &
            (sample["gdp_per_capita"] > 0)
        ].copy()

        # Require repeated observations within each country.
        n = sample.groupby("entity_key")["year_key"].transform("count")
        sample = sample[n >= 2].copy()

        if (
            len(sample) < 30 or
            sample.entity_key.nunique() < 3 or
            sample[measure].nunique() < 2
        ):
            continue

        sample["log_displacement"] = np.log1p(sample[measure])
        sample["log_gdp"] = np.log(sample["gdp_per_capita"])

        try:
            model = smf.ols(
                "fertility_rate ~ log_displacement + log_gdp "
                "+ C(entity_key) + C(year_key)",
                data=sample
            ).fit(
                cov_type="cluster",
                cov_kwds={"groups": sample["entity_key"]}
            )

            models.append({
                "measure": measure,
                "lag": lag,
                "observations": int(model.nobs),
                "countries": sample.entity_key.nunique(),
                "coefficient": model.params["log_displacement"],
                "std_error": model.bse["log_displacement"],
                "p_value": model.pvalues["log_displacement"]
            })

        except (ValueError, np.linalg.LinAlgError) as e:
            print(f"Model skipped: {measure}, lag {lag}: {e}")

regression_results = pd.DataFrame(models)

if regression_results.empty:
    print("No valid regression models estimated.")
else:
    display(
        regression_results.sort_values(
            ["measure", "lag"]
        ).round(4)
    )

print("DISPLACEMENT REGRESSION COMPLETED")
print(f"Models estimated: {len(models)}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# DISPLACEMENT PER 1,000: SENSITIVITY ANALYSIS
# ============================================================

# PURPOSE
# Test whether displacement-fertility associations remain
# after adjusting displacement counts for population size.

# METHOD
# 1. Calculate displacement per 1,000 population.
# 2. Use population from the same year as displacement.
# 3. Match exposure at t-lag with fertility at year t.
# 4. Estimate country/year fixed-effects regressions.
# 5. Compare with the original absolute-count models.

# SAFEGUARDS
# - Keep stock, flow, origin and asylum measures separate.
# - Preserve missing values; never replace NULL with zero.
# - Exclude missing or nonpositive population denominators.
# - Use country-clustered standard errors.
# - Different model samples may affect comparisons.
# - Rates are contextual measures, not individual exposure.
# - No Gold data is modified.

import statsmodels.formula.api as smf

sensitivity = []

# Outcome and controls remain at fertility observation year t.
outcome = df[
    ["entity_key", "year_key", "fertility_rate", "gdp_per_capita"]
].copy()

for measure in MEASURES:

    # Normalize at exposure year, BEFORE shifting to outcome year.
    exposure = df[
        ["entity_key", "year_key", measure, "population"]
    ].copy()

    exposure["rate"] = np.where(
        (exposure["population"] > 0) & (exposure[measure] >= 0),
        exposure[measure] / exposure["population"] * 1000,
        np.nan
    )

    for lag in LAGS:

        shifted = exposure[
            ["entity_key", "year_key", "rate"]
        ].copy()

        shifted["year_key"] += lag

        sample = outcome.merge(
            shifted,
            on=["entity_key", "year_key"],
            how="inner",
            validate="one_to_one"
        ).replace([np.inf, -np.inf], np.nan).dropna()

        sample = sample[
            (sample["rate"] >= 0) &
            (sample["gdp_per_capita"] > 0)
        ].copy()

        n = sample.groupby("entity_key")["year_key"].transform("count")
        sample = sample[n >= 2].copy()

        if (
            len(sample) < 30 or
            sample.entity_key.nunique() < 3 or
            sample["rate"].nunique() < 2
        ):
            continue

        sample["log_displacement"] = np.log1p(sample["rate"])
        sample["log_gdp"] = np.log(sample["gdp_per_capita"])

        try:
            model = smf.ols(
                "fertility_rate ~ log_displacement + log_gdp "
                "+ C(entity_key) + C(year_key)",
                data=sample
            ).fit(
                cov_type="cluster",
                cov_kwds={"groups": sample["entity_key"]}
            )

            sensitivity.append({
                "measure": measure,
                "lag": lag,
                "observations": int(model.nobs),
                "countries": sample.entity_key.nunique(),
                "coefficient_per_1000": model.params["log_displacement"],
                "p_value_per_1000": model.pvalues["log_displacement"]
            })

        except (ValueError, np.linalg.LinAlgError) as e:
            print(f"Skipped {measure}, lag {lag}: {e}")

# Compare normalized and original specifications.
sensitivity_df = pd.DataFrame(sensitivity)

if sensitivity_df.empty:
    print("No sensitivity models estimated.")
else:
    comparison = sensitivity_df.merge(
        regression_results[
            ["measure", "lag", "observations", "coefficient", "p_value"]
        ].rename(columns={
            "observations": "original_n",
            "coefficient": "original_coef",
            "p_value": "original_p"
        }),
        on=["measure", "lag"],
        how="left",
        validate="one_to_one"
    )

    display(
        comparison.sort_values(["measure", "lag"]).round(4)
    )

print("DISPLACEMENT SENSITIVITY COMPLETED")
print(f"Models estimated: {len(sensitivity)}")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT — DISPLACEMENT & FERTILITY
# ============================================================

# PURPOSE
# Preserve correlations, fixed-effects regressions and
# population-normalized sensitivity results for Power BI.

# METHOD
# Export existing pandas DataFrames into one validated JSON.

# No statistical recalculation or Gold modifications.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "correlations": correlations,
    "regressions": regression_results,
    "sensitivity": sensitivity_df
}

for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty result: {name}"
    )

payload = {
    "research_domain": "DISPLACEMENT",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "displacement.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

saved = json.loads(target.read_text(encoding="utf-8"))

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("DISPLACEMENT RESULTS EXPORTED")
print(f"File         : {target.name}")
print(f"Correlations : {len(correlations)}")
print(f"Regressions  : {len(regression_results)}")
print(f"Sensitivity  : {len(sensitivity_df)}")
print(f"Total        : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
