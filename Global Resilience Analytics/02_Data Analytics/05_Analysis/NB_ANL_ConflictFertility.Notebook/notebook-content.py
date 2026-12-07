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
## NB_ANL_ConflictFertility

### Research objective

Investigate how armed conflict intensity relates to fertility
outcomes, including immediate and delayed associations.

### Research questions

1. Is conflict intensity associated with fertility rates?
2. Do associations differ between concurrent and lagged exposure?
3. Are civilian fatalities associated with fertility differently
   from overall conflict intensity?
4. Do associations persist after accounting for socioeconomic
   conditions?
5. Is there evidence worth investigating for fertility postponement
   or subsequent recovery?

### Data sources

- UCDP: fact_conflict_country_year
- World Bank: fact_fertility, fact_country_context
- Geography: dim_entity
- Indicators: dim_indicator

### Analytical unit

Country-year.

### Variables

Outcome:
- Total fertility rate (births per woman)

Predictors:
- Conflict event count
- Conflict fatalities
- Civilian fatalities

Controls:
- GDP per capita
- Unemployment rate

### Methods

1. Construct country-year analytical samples.
2. Examine descriptive correlations.
3. Compare concurrent and lagged associations (0, 1, 3, 5 years).
4. Estimate country and year fixed-effects regressions.
5. Report sample size, coefficients, uncertainty and limitations.

### Methodological safeguards

- Missing conflict observations are not treated as zero.
- Historical countries are not mapped to modern states.
- Country and regional aggregates are excluded.
- Calendar-year lags are used.
- Different models may use different samples.
- Correlation does not establish causality.
- Total fertility rate does not measure fertility intentions.
- Recovery cannot be inferred from missing conflict events.
- Fertility postponement cannot be established from TFR alone.

### Output

Read-only statistical results and diagnostics.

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
# ANALYTICAL SAMPLE
# ============================================================

from pyspark.sql import functions as F
import numpy as np
import pandas as pd

# Purpose:
# Build a country-year sample for conflict-fertility research.

# Method:
# Join fertility, conflict and selected economic indicators
# using canonical country-year keys.

# Rules:
# Preserve NULLs, exclude aggregates and historical entities,
# and do not interpret missing UCDP records as zero conflict.

countries = (
    spark.table("dbo.dim_entity")
    .filter(
        (F.col("is_country_level") == True) &
        (F.col("is_aggregate") == False) &
        F.col("canonical_country_iso3").isNotNull()
    )
    .select("entity_key", "entity_name")
)

fertility = (
    spark.table("dbo.fact_fertility")
    .select(
        "entity_key", "year_key",
        F.col("value").cast("double").alias("fertility_rate")
    )
    .join(countries, "entity_key")
)

conflict = (
    spark.table("dbo.fact_conflict_country_year")
    .select(
        "entity_key", "year_key",
        "conflict_event_count",
        "deaths_best",
        "civilian_deaths"
    )
)

# Select World Bank controls using the Gold indicator registry.
codes = {
    "NY.GDP.PCAP.CD": "gdp_per_capita",
    "SL.UEM.TOTL.ZS": "unemployment_pct"
}

indicators = (
    spark.table("dbo.dim_indicator")
    .filter(
        (F.col("source_system") == "WORLD_BANK") &
        F.col("indicator_code").isin(list(codes))
    )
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

# Preserve fertility observations even when predictors are missing.
base = (
    fertility
    .join(conflict, ["entity_key", "year_key"], "left")
    .join(context, ["entity_key", "year_key"], "left")
)

# Calendar-year exposure: year t outcome, year t-lag conflict.
# Always read historical values from the unchanged conflict source.
for lag in [1, 3, 5]:
    historical = conflict.select(
        "entity_key",
        (F.col("year_key") + lag).alias("year_key"),
        F.col("conflict_event_count").alias(f"events_lag{lag}"),
        F.col("deaths_best").alias(f"deaths_lag{lag}")
    )
    base = base.join(historical, ["entity_key", "year_key"], "left")

assert base.groupBy("entity_key", "year_key").count().filter("count > 1").count() == 0

# Small country-year sample suitable for local statistical modeling.
df = base.toPandas()

print("ANALYTICAL SAMPLE")
print(f"Country-years : {len(df):,}")
print(f"Countries     : {df.entity_key.nunique()}")
print(f"Years         : {df.year_key.min()}–{df.year_key.max()}")
print(f"Conflict rows : {df.conflict_event_count.notna().sum():,}")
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

# Purpose:
# Compare same-year and delayed conflict-fertility associations.

# Method:
# Calculate Pearson and Spearman correlations for each
# conflict measure and calendar lag.

# Interpretation:
# Correlations describe associations, not causal effects.
# Each lag uses its own available sample.

from scipy.stats import pearsonr, spearmanr

MEASURES = {
    "conflict_event_count": "Conflict events",
    "deaths_best": "Conflict fatalities",
    "civilian_deaths": "Civilian fatalities"
}

for lag in [1, 3, 5]:
    MEASURES[f"events_lag{lag}"] = f"Conflict events (lag {lag})"
    MEASURES[f"deaths_lag{lag}"] = f"Fatalities (lag {lag})"

results = []

for col, label in MEASURES.items():

    sample = df[["fertility_rate", col]].dropna()
    sample = sample[
        (sample[col] >= 0) &
        np.isfinite(sample["fertility_rate"]) &
        np.isfinite(sample[col])
    ]

    if len(sample) < 3:
        continue

    x = np.log1p(sample[col])
    y = sample["fertility_rate"]

    if x.nunique() < 2 or y.nunique() < 2:
        continue

    results.append({
        "measure": label,
        "observations": len(sample),
        "pearson_r": pearsonr(x, y).statistic,
        "spearman_r": spearmanr(x, y).statistic
    })

correlations = pd.DataFrame(results)

if correlations.empty:
    print("No valid correlation samples available.")
else:
    display(correlations.round(4))

print("CORRELATION ANALYSIS COMPLETED")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# PANEL REGRESSION
# ============================================================

# Purpose:
# Estimate within-country associations between conflict
# intensity and fertility while accounting for common
# year effects and selected socioeconomic conditions.

# Method:
# Country and year fixed-effects OLS with country-clustered SE.

# Rules:
# - Separate sample for each lag.
# - No zero-imputation of missing conflict exposure.
# - No causal interpretation of regression coefficients.
# - Report sample sizes and uncertainty.

import statsmodels.formula.api as smf

models = []

for lag in [0, 1, 3, 5]:

    exposure = (
        "deaths_best" if lag == 0
        else f"deaths_lag{lag}"
    )

    sample = df[
        [
            "entity_key", "year_key", "fertility_rate",
            exposure, "gdp_per_capita", "unemployment_pct"
        ]
    ].replace([np.inf, -np.inf], np.nan).dropna().copy()

    sample = sample[
        (sample[exposure] >= 0) &
        (sample["gdp_per_capita"] > 0)
    ]

    # Countries need repeated observations for within-country analysis.
    counts = sample.groupby("entity_key")["year_key"].transform("count")
    sample = sample[counts >= 2].copy()

    if (
        len(sample) < 30 or
        sample["entity_key"].nunique() < 3 or
        sample[exposure].nunique() < 2
    ):
        print(f"Lag {lag}: insufficient sample")
        continue

    sample["log_conflict"] = np.log1p(sample[exposure])
    sample["log_gdp"] = np.log(sample["gdp_per_capita"])

    formula = (
        "fertility_rate ~ log_conflict + log_gdp "
        "+ unemployment_pct "
        "+ C(entity_key) + C(year_key)"
    )

    try:
        model = smf.ols(formula, data=sample).fit(
            cov_type="cluster",
            cov_kwds={
                "groups": sample["entity_key"]
            }
        )

        models.append({
            "lag": lag,
            "observations": int(model.nobs),
            "countries": sample.entity_key.nunique(),
            "coefficient": model.params["log_conflict"],
            "std_error": model.bse["log_conflict"],
            "p_value": model.pvalues["log_conflict"],
            "r_squared": model.rsquared
        })

    except (ValueError, np.linalg.LinAlgError) as e:
        print(f"Lag {lag}: estimation failed: {e}")

regression_results = pd.DataFrame(models)

if regression_results.empty:
    print("No regression models estimated.")
else:
    display(regression_results.round(4))

print("PANEL REGRESSION COMPLETED")
print("Models estimated:", len(models))
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CONFLICT-FERTILITY DYNAMICS
# ============================================================

# PURPOSE
# Examine fertility trajectories before and after years of
# unusually high conflict intensity.

# METHOD
# 1. Identify high-intensity years using the country-specific
#    75th percentile of positive recorded conflict fatalities.
# 2. Compare fertility from t-10 through t+15.
# 3. Calculate changes relative to fertility at t-1.
# 4. Compare available and balanced event samples.

# IMPORTANT
# - High-intensity years are not necessarily conflict onsets.
# - Consecutive event-years may have overlapping windows.
# - Balanced sampling reduces sample-composition differences,
#   but does not eliminate selection bias.
# - TFR changes do not establish fertility postponement.
# - No Gold data is modified.

import pandas as pd
import numpy as np

WINDOW = [-10, -7, -5, -3, -1, 0, 1, 3, 5, 7, 10, 15]

# 1. Identify high-intensity conflict years.
events = df.loc[
    df["deaths_best"].notna() & (df["deaths_best"] > 0),
    ["entity_key", "year_key", "deaths_best"]
].copy()

events["threshold"] = events.groupby("entity_key")[
    "deaths_best"
].transform(lambda x: x.quantile(0.75))

events = (
    events.loc[events["deaths_best"] >= events["threshold"],
               ["entity_key", "year_key"]]
    .rename(columns={"year_key": "event_year"})
    .drop_duplicates()
)

# 2. Align fertility observations by exact calendar year.
fertility = df[
    ["entity_key", "year_key", "fertility_rate"]
].copy()

aligned = pd.concat([
    events.assign(
        year_key=lambda x: x["event_year"] + offset,
        relative_year=offset
    ).merge(
        fertility,
        on=["entity_key", "year_key"],
        how="left",
        validate="many_to_one"
    )
    for offset in WINDOW
], ignore_index=True)

# 3. Baseline fertility at t-1.
baseline = (
    aligned.loc[
        aligned["relative_year"] == -1,
        ["entity_key", "event_year", "fertility_rate"]
    ]
    .rename(columns={"fertility_rate": "baseline_fertility"})
)

aligned = aligned.merge(
    baseline,
    on=["entity_key", "event_year"],
    how="left",
    validate="many_to_one"
)

aligned["fertility_change"] = (
    aligned["fertility_rate"] - aligned["baseline_fertility"]
)

# 4. Identify event-years with complete fertility coverage.
complete = (
    aligned.groupby(["entity_key", "event_year"])
    ["fertility_rate"]
    .count()
)

balanced_events = complete[complete == len(WINDOW)].index

aligned["sample"] = "AVAILABLE"

balanced = aligned.set_index(
    ["entity_key", "event_year"]
).loc[balanced_events].reset_index().copy()

balanced["sample"] = "BALANCED"

# 5. Compare both samples.
combined = pd.concat([aligned, balanced], ignore_index=True)

results = (
    combined.dropna(subset=[
        "fertility_rate", "baseline_fertility"
    ])
    .groupby(["sample", "relative_year"])
    .agg(
        observations=("fertility_change", "size"),
        countries=("entity_key", "nunique"),
        mean_fertility=("fertility_rate", "mean"),
        mean_change=("fertility_change", "mean"),
        median_change=("fertility_change", "median")
    )
    .reset_index()
    .sort_values(["sample", "relative_year"])
)

display(results.round(4))

print("EXTENDED CONFLICT-FERTILITY ANALYSIS")
print(f"High-intensity event-years : {len(events):,}")
print(f"Balanced event-years       : {len(balanced_events):,}")
print(f"Balanced countries         : {balanced.entity_key.nunique()}")
print(f"Time points                : {WINDOW}")
print("Gold modified             : NO")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# FERTILITY TREND BEFORE VS AFTER CONFLICT
# ============================================================

# PURPOSE
# Compare annual fertility trends before and after years
# of unusually high conflict intensity.

# METHOD
# 1. Use the event-aligned fertility data from CELL 5.
# 2. Require observations at t-5, t-1, t+1 and t+5.
# 3. Calculate annualized TFR changes for equal 4-year periods.
# 4. Compare changes within the same event-years.

# INTERPRETATION
# Negative trend_difference = faster fertility decline after
# the high-intensity conflict year.

# LIMITATIONS
# - Descriptive comparison, not causal inference.
# - Conflict may continue throughout the post-event period.
# - Overlapping event windows are not independent.
# - Does not establish fertility postponement or recovery.
# - Gold tables remain unchanged.

import numpy as np
import pandas as pd

# One row per event-year, one column per relative year.
wide = aligned.pivot_table(
    index=["entity_key", "event_year"],
    columns="relative_year",
    values="fertility_rate",
    aggfunc="first"
)

# Require the same event-years before and after.
required = [-5, -1, 1, 5]
sample = wide.dropna(subset=required).copy()

# Annualized changes in births per woman per year.
sample["trend_before"] = (sample[-1] - sample[-5]) / 4
sample["trend_after"] = (sample[5] - sample[1]) / 4
sample["trend_difference"] = (
    sample["trend_after"] - sample["trend_before"]
)

summary = pd.DataFrame([{
    "event_years": len(sample),
    "countries": sample.index.get_level_values("entity_key").nunique(),
    "mean_trend_before": sample["trend_before"].mean(),
    "mean_trend_after": sample["trend_after"].mean(),
    "mean_difference": sample["trend_difference"].mean(),
    "median_difference": sample["trend_difference"].median(),
    "faster_decline_pct": (
        sample["trend_difference"].lt(0).mean() * 100
    )
}])

display(summary.round(4))

print("FERTILITY TREND COMPARISON COMPLETED")
print("Gold modified: NO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT CONFLICT & FERTILITY RESULTS
# ============================================================

# PURPOSE
# Preserve all completed conflict-fertility research results
# for future Semantic Model and Power BI visualization.

# METHOD
# Export four existing pandas DataFrames into one JSON file.

# SAFEGUARDS
# - No statistical recalculation.
# - No Gold modifications.
# - Preserve original values and model metadata.
# - Validate all four exported result groups.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "correlations": correlations,
    "regressions": regression_results,
    "dynamics": results,
    "trend_comparison": summary
}

# Validate before exporting.
for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty DataFrame: {name}"
    )

payload = {
    "research_domain": "CONFLICT",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "conflict.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

# Verify saved results.
saved = json.loads(target.read_text(encoding="utf-8"))

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("CONFLICT RESULTS EXPORTED")
print(f"File             : {target.name}")
print(f"Correlations     : {len(correlations)}")
print(f"Regressions      : {len(regression_results)}")
print(f"Dynamics         : {len(results)}")
print(f"Trend comparison : {len(summary)}")
print(f"Total            : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
