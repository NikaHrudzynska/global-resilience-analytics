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
## NB_ANL_FamilySupportFertility

### Research objective

Investigate how parental employment, family care policies
and child social protection relate to fertility outcomes
and the conditions required to raise children.

### Research questions

1. How is parental labour-force participation associated
   with fertility?

2. Do associations differ by sex, household structure
   and presence or number of children?

3. What family-support and care-policy indicators
   are available across countries?

4. How is child social protection associated with fertility?

5. Could family support moderate the relationship between
   socioeconomic destabilization and fertility?

### Data sources

- ILOSTAT: fact_parent_labour
- ILO Care: fact_care_policy
- UNICEF: fact_child_social_protection
- World Bank: fact_fertility, fact_country_context
- Gold dimensions: entity, indicator, population group

### Analytical approach

A. Parent Labour -> Fertility

- Indicator-specific and demographic-group-specific analysis
- Concurrent and lagged correlations
- Country/year fixed-effects regression
- GDP per capita as an economic control

B. Care Policy Coverage

- Indicator-level availability
- Numeric and categorical policy values
- Country and reference-year coverage

C. Child Social Protection -> Fertility

- Cross-sectional analysis for 2024
- Pearson and Spearman correlations
- No country fixed-effects regression for one-year data

### Temporal approach

Parent labour:
- Correlation lags: 0, 1, 3 and 5 years
- Regression lags: 0 and 3 years

Care policies:
- Preserve reference_year.
- Do not assume policies remained unchanged after that year.

Child social protection:
- Use the available 2024 observations.

### Methodological safeguards

- Preserve original population groups.
- Do not combine FEMALE, MALE and TOTAL.
- Do not combine different household or child categories.
- Do not treat parental employment as a direct measure
  of women's fertility intentions.
- Do not interpret missing policy values as absence of policy.
- Do not convert categorical policy values to numeric.
- Do not infer causal effects from correlations or regressions.
- Do not require all sources to overlap simultaneously.

### Visualization readiness

Results preserve:

- Source system
- Indicator code and name
- Population group
- Measurement unit
- Research relationship
- Calendar lag
- Observations and countries
- Statistical estimates
- Model specification

### Output

In-memory analytical DataFrames:

- coverage_results
- correlations
- regression_results
- care_policy_summary
- child_protection_results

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
# FAMILY SUPPORT COVERAGE & ANALYTICAL DATA
# ============================================================

# PURPOSE
# Prepare family-support indicators using existing Gold data.

# METHOD
# 1. Select canonical country-level geography.
# 2. Preserve ILOSTAT demographic groups.
# 3. Preserve numeric and categorical ILO Care values.
# 4. Keep UNICEF observations at their original annual grain.
# 5. Prepare fertility and GDP for subsequent analysis.

# SAFEGUARDS
# - No demographic aggregation.
# - No policy-value imputation.
# - No artificial annual policy observations.
# - No Gold modifications.

from pyspark.sql import functions as F
import pandas as pd
import numpy as np

# 1. Canonical modern countries.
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

# 2. Indicator metadata.
# Rename unit before joins to avoid ambiguous references.
indicators = spark.table("dbo.dim_indicator").select(
    "indicator_key",
    "indicator_code",
    "indicator_name",
    F.col("unit").alias("indicator_unit")
)

# 3. Population-group metadata.
groups = spark.table("dbo.dim_population_group").select(
    "population_group_key",
    "sex",
    "household_type",
    "children_category"
)

# 4. ILOSTAT: preserve demographic breakdowns.
labour = (
    spark.table("dbo.fact_parent_labour")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .join(groups, "population_group_key")
    .select(
        "entity_key",
        "year_key",
        "indicator_code",
        "indicator_name",
        "population_group_key",
        "sex",
        "household_type",
        "children_category",
        F.col("indicator_unit").alias("unit"),
        F.col("labour_force_participation_rate")
         .cast("double").alias("value")
    )
    .toPandas()
)

# Keep original demographic identifiers.
# No combining of different sex or household categories.
labour["source_system"] = "ILOSTAT"
labour["domain"] = "PARENT_LABOUR"

# 5. ILO Care: preserve numeric and categorical values.
care = (
    spark.table("dbo.fact_care_policy")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .select(
        "entity_key",
        "reference_year",
        "indicator_code",
        "indicator_name",
        "indicator_value_id",
        "topic",
        "value_raw",
        "value_numeric",
        "value_label",
        F.col("indicator_unit").alias("unit")
    )
    .toPandas()
)

care["source_system"] = "ILO_CARE"
care["domain"] = "CARE_POLICY"

# 6. UNICEF: child social protection coverage.
child = (
    spark.table("dbo.fact_child_social_protection")
    .join(countries, "entity_key")
    .join(indicators, "indicator_key")
    .select(
        "entity_key",
        "year_key",
        "indicator_code",
        "indicator_name",
        F.col("indicator_unit").alias("unit"),
        F.col("value_pct").cast("double").alias("value")
    )
    .toPandas()
)

child["source_system"] = "UNICEF"
child["domain"] = "CHILD_SOCIAL_PROTECTION"

# 7. Fertility outcome.
fertility = (
    spark.table("dbo.fact_fertility")
    .join(countries, "entity_key")
    .select(
        "entity_key",
        "year_key",
        F.col("value").cast("double").alias("fertility_rate")
    )
    .toPandas()
)

# 8. GDP per capita as an economic control.
gdp_indicator = (
    spark.table("dbo.dim_indicator")
    .filter(F.col("indicator_code") == "NY.GDP.PCAP.CD")
    .select("indicator_key")
)

gdp = (
    spark.table("dbo.fact_country_context")
    .join(gdp_indicator, "indicator_key")
    .join(countries, "entity_key")
    .select(
        "entity_key",
        "year_key",
        F.col("value").cast("double").alias("gdp_per_capita")
    )
    .toPandas()
)

# 9. Validate analytical grains before statistical joins.
assert not labour.duplicated(
    ["entity_key", "year_key", "indicator_code",
     "population_group_key"]
).any(), "Duplicate ILOSTAT analytical grain"

assert not child.duplicated(
    ["entity_key", "year_key", "indicator_code"]
).any(), "Duplicate UNICEF analytical grain"

assert not fertility.duplicated(
    ["entity_key", "year_key"]
).any(), "Duplicate fertility analytical grain"

assert not gdp.duplicated(
    ["entity_key", "year_key"]
).any(), "Duplicate GDP analytical grain"

# 10. Coverage: each indicator and demographic group separately.
labour_coverage = (
    labour.groupby(
        ["source_system", "domain", "indicator_code",
         "indicator_name", "unit", "population_group_key"],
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

care_coverage = (
    care.groupby(
        ["indicator_code", "indicator_name", "unit"],
        dropna=False
    )
    .agg(
        observations=("entity_key", "size"),
        countries=("entity_key", "nunique"),
        first_year=("reference_year", "min"),
        last_year=("reference_year", "max")
    )
    .reset_index()
)

care_coverage["source_system"] = "ILO_CARE"
care_coverage["domain"] = "CARE_POLICY"
care_coverage["population_group_key"] = None

child_coverage = (
    child.groupby(
        ["source_system", "domain", "indicator_code",
         "indicator_name", "unit"],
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

child_coverage["population_group_key"] = None

coverage_results = pd.concat(
    [labour_coverage, care_coverage, child_coverage],
    ignore_index=True
)

display(coverage_results)

print("FAMILY SUPPORT DATA READY")
print(f"ILOSTAT observations : {len(labour):,}")
print(f"ILOSTAT groups       : {labour.population_group_key.nunique()}")
print(f"ILO Care observations: {len(care):,}")
print(f"ILO Care indicators  : {care.indicator_code.nunique()}")
print(f"UNICEF observations  : {len(child):,}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# PARENT LABOUR & FERTILITY
# ============================================================

# PURPOSE
# Investigate how parental labour-force participation relates
# to fertility across demographic and household groups.

# METHOD
# - Analyze each indicator and population group separately.
# - Match labour at t-lag with fertility at year t.
# - Calculate Pearson/Spearman correlations.
# - Estimate country/year fixed-effects models.

# SAFEGUARDS
# - Do not combine FEMALE, MALE or TOTAL.
# - Do not combine household or children categories.
# - Use exact calendar-year matching.
# - No causal interpretation.
# - Parental employment may itself depend on prior fertility.
# - No Gold modifications.

from scipy.stats import pearsonr, spearmanr
import statsmodels.formula.api as smf

LAGS = [0, 1, 3, 5]
MODEL_LAGS = [0, 3]

correlation_rows = []
model_rows = []

# Reusable outcome with economic control.
outcomes = fertility.merge(
    gdp,
    on=["entity_key", "year_key"],
    how="left",
    validate="one_to_one"
)

for (indicator, group), data in labour.groupby(
    ["indicator_code", "population_group_key"],
    dropna=False
):

    metadata = data.iloc[0]

    exposure = data[
        ["entity_key", "year_key", "value"]
    ].copy()

    for lag in LAGS:

        # Labour observed at t-lag, fertility observed at t.
        shifted = exposure.copy()
        shifted["year_key"] += lag

        sample = outcomes.merge(
            shifted,
            on=["entity_key", "year_key"],
            how="inner",
            validate="one_to_one"
        )

        sample = (
            sample.replace([np.inf, -np.inf], np.nan)
            .dropna(subset=["fertility_rate", "value"])
            .copy()
        )

        if (
            len(sample) < 30 or
            sample["value"].nunique() < 2 or
            sample["fertility_rate"].nunique() < 2
        ):
            continue

        # Descriptive correlations.
        correlation_rows.append({
            "research_domain": "FAMILY_SUPPORT",
            "source_system": "ILOSTAT",
            "indicator_code": indicator,
            "indicator_name": metadata["indicator_name"],
            "population_group_key": group,
            "sex": metadata["sex"],
            "household_type": metadata["household_type"],
            "children_category": metadata["children_category"],
            "unit": metadata["unit"],
            "relationship": "PARENT_LABOUR_TO_FERTILITY",
            "lag_years": lag,
            "observations": len(sample),
            "countries": sample.entity_key.nunique(),
            "pearson_r": pearsonr(
                sample["value"], sample["fertility_rate"]
            ).statistic,
            "spearman_r": spearmanr(
                sample["value"], sample["fertility_rate"]
            ).statistic
        })

        # Fixed-effects regression only for selected lags.
        if lag not in MODEL_LAGS:
            continue

        reg = sample.dropna(
            subset=["gdp_per_capita"]
        ).copy()

        reg = reg[reg["gdp_per_capita"] > 0]

        counts = reg.groupby("entity_key")[
            "year_key"
        ].transform("count")

        reg = reg[counts >= 2].copy()

        if (
            len(reg) < 50 or
            reg.entity_key.nunique() < 5 or
            reg["value"].nunique() < 2
        ):
            continue

        reg["log_gdp"] = np.log(reg["gdp_per_capita"])

        try:
            model = smf.ols(
                "fertility_rate ~ value + log_gdp "
                "+ C(entity_key) + C(year_key)",
                data=reg
            ).fit(
                cov_type="cluster",
                cov_kwds={"groups": reg["entity_key"]}
            )

            model_rows.append({
                "research_domain": "FAMILY_SUPPORT",
                "source_system": "ILOSTAT",
                "indicator_code": indicator,
                "indicator_name": metadata["indicator_name"],
                "population_group_key": group,
                "sex": metadata["sex"],
                "household_type": metadata["household_type"],
                "children_category": metadata["children_category"],
                "unit": metadata["unit"],
                "relationship": "PARENT_LABOUR_TO_FERTILITY",
                "outcome": "fertility_rate",
                "predictor": "labour_force_participation_rate",
                "lag_years": lag,
                "model_type": "COUNTRY_YEAR_FE",
                "controls": "GDP_PER_CAPITA",
                "observations": int(model.nobs),
                "countries": reg.entity_key.nunique(),
                "coefficient": model.params["value"],
                "std_error": model.bse["value"],
                "p_value": model.pvalues["value"],
                "r_squared": model.rsquared
            })

        except (ValueError, np.linalg.LinAlgError) as e:
            print(f"Skipped {indicator}, group {group}, lag {lag}: {e}")

correlations = pd.DataFrame(correlation_rows)
regression_results = pd.DataFrame(model_rows)

print("PARENT LABOUR ANALYSIS COMPLETED")
print(f"Correlations : {len(correlations)}")
print(f"FE models    : {len(regression_results)}")

if not correlations.empty:
    display(
        correlations.sort_values(
            ["indicator_code", "population_group_key", "lag_years"]
        ).round(4)
    )

if not regression_results.empty:
    display(
        regression_results.sort_values(
            ["indicator_code", "population_group_key", "lag_years"]
        ).round(4)
    )



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CARE POLICIES & CHILD SOCIAL PROTECTION
# ============================================================

# PURPOSE
# Assess existing family-care policies and child social
# protection as potential family-support conditions.

# METHOD
# A. Describe ILO Care coverage without converting
#    categorical values into numeric measures.
# B. Examine UNICEF child social protection and fertility
#    using the available same-year cross-sectional sample.

# SAFEGUARDS
# - Do not assume policies remain valid after reference_year.
# - Do not interpret missing policies as absent policies.
# - Do not combine incompatible policy indicators.
# - Do not use country fixed effects for one-year UNICEF data.
# - No causal interpretation.
# - No Gold modifications.

from scipy.stats import pearsonr, spearmanr

# ------------------------------------------------------------
# A. ILO CARE POLICY COVERAGE
# ------------------------------------------------------------

# Count observations by indicator and reference year.
# Keep numeric and categorical values distinct.
care_policy_summary = (
    care.groupby(
        ["indicator_code", "indicator_name", "topic",
         "reference_year", "unit"],
        dropna=False
    )
    .agg(
        observations=("entity_key", "size"),
        countries=("entity_key", "nunique"),
        numeric_values=("value_numeric", "count"),
        categorical_values=("value_label", "count")
    )
    .reset_index()
)

display(
    care_policy_summary.sort_values(
        ["indicator_code", "reference_year"]
    )
)

print("ILO CARE POLICY COVERAGE")
print(f"Indicators : {care.indicator_code.nunique()}")
print(f"Countries  : {care.entity_key.nunique()}")
print(f"Years      : {care.reference_year.nunique()}")

# ------------------------------------------------------------
# B. UNICEF CHILD SOCIAL PROTECTION × FERTILITY
# ------------------------------------------------------------

# Use exact country-year matches.
# UNICEF currently provides observations for 2024.
child_sample = (
    child.merge(
        fertility,
        on=["entity_key", "year_key"],
        how="inner",
        validate="one_to_one"
    )
    .replace([np.inf, -np.inf], np.nan)
    .dropna(subset=["value", "fertility_rate"])
    .copy()
)

child_rows = []

for indicator, sample in child_sample.groupby("indicator_code"):

    if (
        len(sample) < 3 or
        sample["value"].nunique() < 2 or
        sample["fertility_rate"].nunique() < 2
    ):
        continue

    metadata = sample.iloc[0]

    child_rows.append({
        "research_domain": "FAMILY_SUPPORT",
        "source_system": "UNICEF",
        "indicator_code": indicator,
        "indicator_name": metadata["indicator_name"],
        "unit": metadata["unit"],
        "relationship": "CHILD_PROTECTION_TO_FERTILITY",
        "year": int(sample["year_key"].iloc[0]),
        "observations": len(sample),
        "countries": sample.entity_key.nunique(),
        "pearson_r": pearsonr(
            sample["value"], sample["fertility_rate"]
        ).statistic,
        "spearman_r": spearmanr(
            sample["value"], sample["fertility_rate"]
        ).statistic,
        "model_type": "CROSS_SECTIONAL_CORRELATION"
    })

child_protection_results = pd.DataFrame(child_rows)

if child_protection_results.empty:
    print("No eligible UNICEF-fertility sample.")
else:
    display(child_protection_results.round(4))

# ------------------------------------------------------------
# C. FINAL SUMMARY
# ------------------------------------------------------------

print("FAMILY SUPPORT ANALYSIS COMPLETED")
print(f"ILOSTAT correlations : {len(correlations)}")
print(f"ILOSTAT FE models    : {len(regression_results)}")
print(f"ILO Care indicators  : {care.indicator_code.nunique()}")
print(f"UNICEF results       : {len(child_protection_results)}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXPORT FAMILY SUPPORT RESULTS
# ============================================================

# PURPOSE
# Preserve family-support research results for Semantic Model
# and Power BI, including demographic and policy metadata.

# METHOD
# Export five existing pandas DataFrames into one JSON file.

# RULES
# - No statistical recalculation.
# - No Gold modifications.
# - Preserve original numeric precision and metadata.
# - Validate exported row counts.

from pathlib import Path
import json
import pandas as pd

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUTS = {
    "coverage": coverage_results,
    "correlations": correlations,
    "regressions": regression_results,
    "care_policy": care_policy_summary,
    "child_protection": child_protection_results
}

for name, frame in OUTPUTS.items():
    assert isinstance(frame, pd.DataFrame) and not frame.empty, (
        f"Missing or empty result: {name}"
    )

payload = {
    "research_domain": "FAMILY_SUPPORT",
    "results": {
        name: json.loads(frame.to_json(orient="records"))
        for name, frame in OUTPUTS.items()
    }
}

target = EXPORT_DIR / "family_support.json"

target.write_text(
    json.dumps(payload, ensure_ascii=False),
    encoding="utf-8"
)

saved = json.loads(target.read_text(encoding="utf-8"))

for name, frame in OUTPUTS.items():
    assert len(saved["results"][name]) == len(frame)

print("FAMILY SUPPORT RESULTS EXPORTED")
print(f"File             : {target.name}")
print(f"Coverage         : {len(coverage_results)}")
print(f"Correlations     : {len(correlations)}")
print(f"Regressions      : {len(regression_results)}")
print(f"Care policies    : {len(care_policy_summary)}")
print(f"Child protection : {len(child_protection_results)}")
print(f"Total            : {sum(len(x) for x in OUTPUTS.values())}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
