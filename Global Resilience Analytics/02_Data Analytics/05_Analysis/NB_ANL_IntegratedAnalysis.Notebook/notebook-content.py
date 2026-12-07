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
## NB_ANL_IntegratedAnalysis

### Research objective

Investigate how conflict, forced displacement, living conditions,
women's health and family-support conditions jointly relate to
fertility outcomes.

### Research questions

1. Are conflict and displacement associated with fertility after
   accounting for socioeconomic conditions?

2. Are destabilization measures associated with changes in
   living conditions and health?

3. Do living conditions and health remain associated with
   fertility when destabilization is included in the model?

4. Do economic conditions modify the relationship between
   destabilization and fertility?

5. Are relationships visible immediately or with delays?

### Data sources

Existing Gold:
- fact_fertility
- fact_conflict_country_year
- fact_internal_displacement_country_year
- fact_country_context
- fact_health
- fact_housing

Other existing research:
- NB_ANL_ConflictFertility
- NB_ANL_DisplacementFertility
- NB_ANL_HealthFertility
- NB_ANL_LivingConditionsFertility
- NB_ANL_FamilySupportFertility

### Analytical approach

A. Direct associations

   Destabilization -> Fertility

B. Potential indirect pathways

   Destabilization -> Living Conditions -> Fertility

   Destabilization -> Health -> Fertility

C. Moderation

   Destabilization x Economic Conditions -> Fertility

D. Temporal relationships

   Concurrent and lagged exposure.

### Statistical methods

- Country/year fixed-effects regression
- Country-clustered standard errors
- Separate analytical samples by research question
- Calendar-year lags
- Interaction terms
- Sensitivity comparisons

### Methodological safeguards

- Missing conflict observations are not zero conflict.
- Historical geography is not automatically remapped.
- Different WHO indicators are not pooled.
- Health and housing measures retain their original units.
- Stock and flow displacement measures remain distinct.
- Missing observations are not imputed.
- Separate associations do not establish mediation.
- Interaction terms do not establish causal moderation.
- TFR does not directly measure fertility intentions.
- Fertility postponement cannot be established from TFR alone.

### Visualization readiness

Results retain:

- Research question
- Outcome and predictor
- Indicator metadata
- Lag years
- Model specification
- Sample size and country coverage
- Coefficient, standard error and p-value
- Interpretation limitations

### Output

In-memory DataFrames:

- integrated_sample
- pathway_results
- interaction_results
- integrated_results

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
# INTEGRATED ANALYTICAL SAMPLE
# ============================================================

# PURPOSE
# Build a reusable country-year foundation for integrated
# analysis of destabilization and fertility.

# METHOD
# - Start from fertility observations.
# - Join conflict, displacement and economic conditions.
# - Preserve missing observations.
# - Keep housing indicators separate.

# SAFEGUARDS
# - No complete-case filtering across all variables.
# - No automatic zero-imputation.
# - No historical-country remapping.
# - No Gold modifications.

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

fertility = (
    spark.table("dbo.fact_fertility")
    .join(countries, "entity_key")
    .select(
        "entity_key", "year_key",
        F.col("value").cast("double").alias("fertility_rate")
    )
)

conflict = (
    spark.table("dbo.fact_conflict_country_year")
    .select(
        "entity_key", "year_key",
        F.col("deaths_best").cast("double").alias("conflict_fatalities")
    )
)

displacement = (
    spark.table("dbo.fact_internal_displacement_country_year")
    .select(
        "entity_key", "year_key",
        F.col("conflict_new_displacements")
         .cast("double").alias("conflict_new_displacements")
    )
)

# World Bank controls: resolve codes through the indicator registry.
CODES = {
    "NY.GDP.PCAP.CD": "gdp_per_capita",
    "SL.UEM.TOTL.ZS": "unemployment_pct"
}

indicator_map = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("indicator_code").isin(list(CODES)))
    .select("indicator_key", "indicator_code")
)

context = (
    spark.table("dbo.fact_country_context")
    .join(indicator_map, "indicator_key")
    .groupBy("entity_key", "year_key")
    .pivot("indicator_code", list(CODES))
    .agg(F.first("value"))
)

for code, label in CODES.items():
    context = context.withColumnRenamed(code, label)

# Housing: retain only the known 40% affordability threshold.
# Do not combine different thresholds.
housing = (
    spark.table("dbo.fact_housing")
    .join(
        spark.table("dbo.dim_indicator")
        .select("indicator_key", "indicator_code"),
        "indicator_key"
    )
    .filter(
        (F.col("indicator_code") == "HOUSING_COST_OVERBURDEN") &
        (F.col("affordability_threshold_pct") == 40)
    )
    .filter(F.col("entity_key").isNotNull())
    .select(
        "entity_key",
        "year_key",
        F.col("value_pct").cast("double").alias("housing_overburden_pct")
    )
)

# Preserve fertility observations even when other measures are missing.
base = fertility

for source in [conflict, displacement, context, housing]:
    base = base.join(source, ["entity_key", "year_key"], "left")

assert (
    base.groupBy("entity_key", "year_key")
    .count().filter("count > 1").count() == 0
), "Duplicate integrated country-year grain"

integrated_sample = base.toPandas()

print("INTEGRATED SAMPLE READY")
print(f"Country-years : {len(integrated_sample):,}")
print(f"Countries     : {integrated_sample.entity_key.nunique()}")
print(f"Years         : {integrated_sample.year_key.min()}–"
      f"{integrated_sample.year_key.max()}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# DIRECT & POTENTIAL INDIRECT PATHWAYS
# ============================================================

# PURPOSE
# Examine whether destabilization, living conditions and
# fertility show associations consistent with hypothesized
# direct or indirect research pathways.

# METHOD
# - Estimate separate country/year fixed-effects regressions.
# - Use calendar-year exposure lags.
# - Use GDP control where appropriate.
# - Preserve independent samples for each relationship.

# SAFEGUARDS
# - These are pathway associations, not mediation estimates.
# - Missing values are never converted to zero.
# - No automatic pooling of incompatible indicators.
# - No causal interpretation.

import statsmodels.formula.api as smf

PATHWAYS = [
    ("CONFLICT_TO_FERTILITY",
     "conflict_fatalities", "fertility_rate"),

    ("CONFLICT_TO_GDP",
     "conflict_fatalities", "gdp_per_capita"),

    ("GDP_TO_FERTILITY",
     "gdp_per_capita", "fertility_rate"),

    ("DISPLACEMENT_TO_FERTILITY",
     "conflict_new_displacements", "fertility_rate"),

    ("DISPLACEMENT_TO_HOUSING",
     "conflict_new_displacements", "housing_overburden_pct"),

    ("HOUSING_TO_FERTILITY",
     "housing_overburden_pct", "fertility_rate")
]

LAGS = [0, 3]

pathway_rows = []

for relationship, predictor, outcome in PATHWAYS:

    # GDP is a control only when it is neither
    # the predictor nor the outcome.
    use_gdp = (
        predictor != "gdp_per_capita"
        and outcome != "gdp_per_capita"
    )

    outcome_cols = ["entity_key", "year_key", outcome]

    if use_gdp:
        outcome_cols.append("gdp_per_capita")

    outcomes = integrated_sample[outcome_cols].copy()

    exposure = integrated_sample[
        ["entity_key", "year_key", predictor]
    ].copy()


    for lag in LAGS:

        shifted = exposure.copy()
        shifted["year_key"] += lag

        sample = outcomes.merge(
            shifted,
            on=["entity_key", "year_key"],
            how="inner",
            validate="one_to_one"
        ).replace([np.inf, -np.inf], np.nan)

        # Remove missing values required by the model.
        required = [predictor, outcome]

        if use_gdp:
            required.append("gdp_per_capita")

        sample = sample.dropna(subset=required).copy()


        # Nonnegative crisis counts can be log-transformed.
        log_predictor = predictor in [
            "conflict_fatalities",
            "conflict_new_displacements"
        ]

        if log_predictor:
            sample = sample[sample[predictor] >= 0]

        if predictor == "gdp_per_capita":
            sample = sample[sample[predictor] > 0]

        if outcome == "gdp_per_capita":
            sample = sample[sample[outcome] > 0]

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
            if log_predictor
            else np.log(sample[predictor])
            if predictor == "gdp_per_capita"
            else sample[predictor]
        )

        sample["y"] = (
            np.log(sample[outcome])
            if outcome == "gdp_per_capita"
            else sample[outcome]
        )

        formula = "y ~ x + C(entity_key) + C(year_key)"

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

            pathway_rows.append({
                "research_domain": "INTEGRATED",
                "relationship": relationship,
                "predictor": predictor,
                "outcome": outcome,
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
            print(f"Skipped {relationship}, lag {lag}: {e}")

pathway_results = pd.DataFrame(pathway_rows)

if pathway_results.empty:
    print("No eligible pathway models.")
else:
    display(
        pathway_results.sort_values(
            ["relationship", "lag_years"]
        ).round(4)
    )

print("INTEGRATED PATHWAY ANALYSIS COMPLETED")
print(f"Models estimated: {len(pathway_results)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# INTERACTION MODELS & FINAL SYNTHESIS
# ============================================================

# PURPOSE
# Examine whether economic conditions modify associations
# between destabilization and fertility.

# METHOD
# - Country/year fixed-effects regression.
# - Interaction between crisis exposure and GDP per capita.
# - Country-clustered standard errors.
# - Combine results into visualization-ready metadata.

# SAFEGUARDS
# - Interaction is statistical moderation, not causality.
# - No missing-value imputation.
# - No automatic comparison of coefficients across scales.
# - No Gold modifications.

INTERACTIONS = [
    "conflict_fatalities",
    "conflict_new_displacements"
]

interaction_rows = []

for predictor in INTERACTIONS:

    for lag in [0, 3]:

        exposure = integrated_sample[
            ["entity_key", "year_key", predictor]
        ].copy()

        exposure["year_key"] += lag

        outcomes = integrated_sample[
            ["entity_key", "year_key",
             "fertility_rate", "gdp_per_capita"]
        ].copy()

        sample = outcomes.merge(
            exposure,
            on=["entity_key", "year_key"],
            how="inner",
            validate="one_to_one"
        ).replace([np.inf, -np.inf], np.nan).dropna()

        sample = sample[
            (sample[predictor] >= 0) &
            (sample["gdp_per_capita"] > 0)
        ].copy()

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

        sample["log_exposure"] = np.log1p(sample[predictor])
        sample["log_gdp"] = np.log(sample["gdp_per_capita"])

        # Center GDP to make the main exposure coefficient
        # interpretable at the sample's mean log GDP.
        sample["gdp_centered"] = (
            sample["log_gdp"] - sample["log_gdp"].mean()
        )

        try:
            model = smf.ols(
                "fertility_rate ~ log_exposure * gdp_centered "
                "+ C(entity_key) + C(year_key)",
                data=sample
            ).fit(
                cov_type="cluster",
                cov_kwds={"groups": sample["entity_key"]}
            )

            interaction_rows.append({
                "research_domain": "INTEGRATED",
                "relationship": "ECONOMIC_MODERATION",
                "predictor": predictor,
                "outcome": "fertility_rate",
                "moderator": "gdp_per_capita",
                "lag_years": lag,
                "model_type": "COUNTRY_YEAR_FE_INTERACTION",
                "controls": "GDP_PER_CAPITA",
                "observations": int(model.nobs),
                "countries": sample.entity_key.nunique(),
                "coefficient": model.params[
                    "log_exposure:gdp_centered"
                ],
                "std_error": model.bse[
                    "log_exposure:gdp_centered"
                ],
                "p_value": model.pvalues[
                    "log_exposure:gdp_centered"
                ],
                "r_squared": model.rsquared
            })

        except (ValueError, np.linalg.LinAlgError) as e:
            print(f"Skipped {predictor}, lag {lag}: {e}")

interaction_results = pd.DataFrame(interaction_rows)

# Combine pathway and interaction estimates.
integrated_results = pd.concat(
    [pathway_results, interaction_results],
    ignore_index=True
)

if not interaction_results.empty:
    display(interaction_results.round(4))

if not integrated_results.empty:
    display(
        integrated_results.sort_values(
            ["relationship", "predictor", "lag_years"]
        ).round(4)
    )

print("INTEGRATED ANALYSIS COMPLETED")
print(f"Pathway models     : {len(pathway_results)}")
print(f"Interaction models : {len(interaction_results)}")
print(f"Total results      : {len(integrated_results)}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT INTEGRATED ANALYSIS RESULTS
# ============================================================

# PURPOSE
# Export completed integrated statistical results
# for future Semantic Model and Power BI preparation.

# METHOD
# Save existing pandas DataFrames as one JSON file.

# RULES
# - No statistical recalculation.
# - No Gold table modifications.
# - Preserve model metadata and numeric precision.
# - Fail if expected results are missing.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "pathways": pathway_results,
    "interactions": interaction_results
}

for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty result: {name}"
    )

payload = {
    "research_domain": "INTEGRATED",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "integrated.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

# Validate the saved export.
saved = json.loads(target.read_text(encoding="utf-8"))

assert saved["research_domain"] == "INTEGRATED"

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("INTEGRATED RESULTS EXPORTED")
print(f"File         : {target.name}")
print(f"Pathways     : {len(pathway_results)}")
print(f"Interactions : {len(interaction_results)}")
print(f"Total        : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
