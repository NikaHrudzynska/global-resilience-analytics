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
## NB_ANL_Results_Publish

### Purpose

Consolidate completed analytical research results into
two standardized Delta tables for Microsoft Fabric
Semantic Model and Power BI.

### Input

Seven existing Analysis JSON exports:

1. integrated.json
2. conflict.json
3. displacement.json
4. health.json
5. living_conditions.json
6. family_support.json
7. data_coverage.json

### Expected input

Total research and coverage records: 1,173.

### Output tables

1. anl_research_results

   - Correlations
   - Fixed-effects regressions
   - Sensitivity analysis
   - Interaction models
   - Fertility dynamics
   - Trend comparisons
   - Child social protection correlations

2. anl_data_coverage

   - Domain coverage
   - Temporal coverage
   - Research readiness
   - Indicator coverage
   - Female-specific coverage
   - Family policy coverage

### Methodology

1. Read all existing JSON exports.
2. Validate source files and record counts.
3. Classify results by analytical purpose.
4. Standardize common metadata.
5. Preserve source-specific metadata.
6. Validate all records before publication.
7. Publish two Delta tables.
8. Reconcile published counts with source exports.

### Research safeguards

- No statistical models are recalculated.
- Gold source tables are not modified.
- Original numerical precision is preserved.
- Missing values remain NULL.
- Correlations and regressions remain distinguishable.
- Population groups and indicator units are preserved.
- Temporal alignment and lag definitions are retained.
- Results are observational associations, not causal estimates.

### Visualization readiness

The published tables support:

- Research-domain filtering
- Indicator and population-group comparisons
- Correlation analysis
- Regression coefficients and uncertainty
- Lag comparisons
- Fertility trajectories
- Source and temporal coverage
- Research limitations

### Output

Two standardized Delta tables ready for Semantic Model development.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# ============================================================
# LOAD & VALIDATE ANALYSIS EXPORTS
# ============================================================

# PURPOSE
# Load all required Analysis exports without fixed row counts.

# VALIDATION
# - All seven exports must exist.
# - Research domains must match.
# - Expected result groups must be present.
# - Every result group must contain valid records.
# - Total records are calculated dynamically.

# No Gold modifications.

from pathlib import Path
import json
import pandas as pd
import numpy as np

EXPORT_DIR = Path("/lakehouse/default/Files/analysis_exports")

# Required exports and result groups.
EXPECTED = {
    "INTEGRATED": {
        "file": "integrated.json",
        "groups": ["pathways", "interactions"]
    },
    "CONFLICT": {
        "file": "conflict.json",
        "groups": [
            "correlations", "regressions",
            "dynamics", "trend_comparison"
        ]
    },
    "DISPLACEMENT": {
        "file": "displacement.json",
        "groups": [
            "correlations", "regressions", "sensitivity"
        ]
    },
    "HEALTH": {
        "file": "health.json",
        "groups": [
            "indicator_coverage", "correlations",
            "regressions", "female_coverage"
        ]
    },
    "LIVING_CONDITIONS": {
        "file": "living_conditions.json",
        "groups": ["coverage", "correlations", "regressions"]
    },
    "FAMILY_SUPPORT": {
        "file": "family_support.json",
        "groups": [
            "coverage", "correlations", "regressions",
            "care_policy", "child_protection"
        ]
    },
    "DATA_COVERAGE": {
        "file": "data_coverage.json",
        "groups": [
            "domain_coverage", "temporal_coverage",
            "research_readiness"
        ]
    }
}

records = []
inventory = []

for domain, config in EXPECTED.items():

    path = EXPORT_DIR / config["file"]

    if not path.is_file():
        raise FileNotFoundError(f"Missing export: {path.name}")

    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload.get("research_domain") == domain, (
        f"Domain mismatch: {path.name}"
    )

    groups = payload.get("results", {})

    missing = set(config["groups"]) - set(groups)
    assert not missing, f"{domain}: missing groups {missing}"

    count = 0

    for result_type, rows in groups.items():

        assert isinstance(rows, list), (
            f"{domain}/{result_type}: invalid structure"
        )

        # Empty result groups are allowed when an analytical
        # sample cannot support the corresponding models.
        for row in rows:

            assert isinstance(row, dict), (
                f"{domain}/{result_type}: invalid record"
            )

            records.append({
                **row,
                "research_domain": domain,
                "result_type": result_type,
                "source_notebook_export": path.name
            })

        count += len(rows)

    inventory.append((domain, path.name, count))

all_results = pd.DataFrame(records)

assert not all_results.empty, "No analytical results found"

SOURCE_RECORDS = len(all_results)

display(
    pd.DataFrame(
        inventory,
        columns=["research_domain", "file", "records"]
    )
)

print("ANALYSIS EXPORT VALIDATION PASSED")
print(f"Files   : {len(EXPECTED)}")
print(f"Records : {SOURCE_RECORDS:,}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# STANDARDIZE & CLASSIFY RESULTS
# ============================================================

# PURPOSE
# Prepare two consistent analytical datasets for Power BI.

# METHOD
# 1. Classify results by analytical purpose.
# 2. Standardize common metadata.
# 3. Preserve source-specific attributes in metadata_json.
# 4. Validate record counts and numerical values.

# SAFEGUARDS
# - No statistical recalculation.
# - No rounding of stored coefficients.
# - No replacement of missing values.
# - No loss of source-specific metadata.

RESEARCH_TYPES = {
    "correlations",
    "regressions",
    "sensitivity",
    "pathways",
    "interactions",
    "dynamics",
    "trend_comparison",
    "child_protection"
}

COVERAGE_TYPES = {
    "coverage",
    "indicator_coverage",
    "female_coverage",
    "care_policy",
    "domain_coverage",
    "temporal_coverage",
    "research_readiness"
}

# Fail rather than silently misclassify a new result type.
actual_types = set(all_results["result_type"])
unknown = actual_types - RESEARCH_TYPES - COVERAGE_TYPES

assert not unknown, f"Unclassified result types: {unknown}"

research_raw = all_results[
    all_results["result_type"].isin(RESEARCH_TYPES)
].copy()

coverage_raw = all_results[
    all_results["result_type"].isin(COVERAGE_TYPES)
].copy()

# Common research fields.
RESEARCH_COLUMNS = [
    "research_domain",
    "result_type",
    "source_notebook_export",
    "source_system",
    "relationship",
    "measure",
    "indicator_code",
    "indicator_name",
    "unit",
    "population_group_key",
    "population_group_label",
    "series_detail",
    "temporal_alignment",
    "predictor",
    "outcome",
    "moderator",
    "lag",
    "lag_years",
    "model_type",
    "controls",
    "observations",
    "countries",
    "coefficient",
    "coefficient_per_1000",
    "std_error",
    "p_value",
    "p_value_per_1000",
    "r_squared",
    "pearson_r",
    "spearman_r",
    "sample",
    "relative_year",
    "mean_fertility",
    "mean_change",
    "median_change"
]

# Common coverage fields.
COVERAGE_COLUMNS = [
    "research_domain",
    "result_type",
    "source_notebook_export",
    "source_system",
    "domain",
    "predictor",
    "outcome",
    "indicator_code",
    "indicator_name",
    "unit",
    "population_group_key",
    "series_detail",
    "temporal_alignment",
    "first_year",
    "last_year",
    "reference_year",
    "year",
    "years",
    "lag_years",
    "observations",
    "country_years",
    "matched_country_years",
    "countries",
    "population_groups",
    "female_observations",
    "total_observations",
    "max_country_years",
    "max_countries",
    "status"
]

INTEGER_COLUMNS = {
    "lag", "lag_years", "relative_year",
    "observations", "countries",
    "first_year", "last_year", "reference_year", "year", "years",
    "country_years", "matched_country_years",
    "population_groups",
    "female_observations", "total_observations",
    "max_country_years", "max_countries"
}

FLOAT_COLUMNS = {
    "coefficient", "coefficient_per_1000",
    "std_error", "p_value", "p_value_per_1000",
    "r_squared", "pearson_r", "spearman_r",
    "mean_fertility", "mean_change", "median_change"
}

def standardize(frame, columns):

    result = frame.reindex(columns=columns).copy()

    # Keep original source-specific fields as JSON.
    extra_cols = [c for c in frame.columns if c not in columns]

    # Preserve scalar and list metadata safely.
    # Lists (e.g. available_lags) are kept as JSON arrays.
    def metadata(row):

        values = {}

        for c in extra_cols:
            value = row[c]

            if isinstance(value, (list, tuple, dict, np.ndarray)):
                values[c] = (
                    value.tolist()
                    if isinstance(value, np.ndarray)
                    else value
                )

            elif value is not None and pd.notna(value):
                values[c] = value

        return json.dumps(
            values,
            ensure_ascii=False,
            default=str
        )

    result["metadata_json"] = frame.apply(metadata, axis=1)

    # Normalize numeric fields without changing their values.
    for col in result.columns:

        if col in INTEGER_COLUMNS or col in FLOAT_COLUMNS:
            result[col] = pd.to_numeric(
                result[col], errors="coerce"
            )

    # Standardize lag naming across existing notebooks.
    if "lag" in result.columns and "lag_years" in result.columns:
        result["lag_years"] = result["lag_years"].fillna(
            result["lag"]
        )

    # Preserve missing values for Spark conversion.
    return result.replace([np.inf, -np.inf], np.nan)

research_results = standardize(
    research_raw, RESEARCH_COLUMNS
)

data_coverage = standardize(
    coverage_raw, COVERAGE_COLUMNS
)

# ILOSTAT — POPULATION GROUP DISPLAY LABELS
def population_label(row):

    if (
        row["research_domain"] != "FAMILY_SUPPORT"
        or row["source_system"] != "ILOSTAT"
    ):
        return None

    details = json.loads(row["metadata_json"] or "{}")

    sex = details.get("sex")
    household = details.get("household_type")
    children = details.get("children_category")

    if not all(x is not None for x in [sex, household, children]):
        return None

    household_labels = {
        "LONE_PARENT": "Lone parent",
        "EXTENDED_FAMILY": "Extended family",
        "ONE_PERSON": "One-person household",
        "COUPLE_WITH_CHILDREN": "Couple with children",
        "COUPLE_WITHOUT_CHILDREN": "Couple without children"
    }

    child_labels = {
        "0": "0 children",
        "1": "1 child",
        "2": "2 children",
        "3": "3 children",
        "3_": "3+ children",
        "YES": "Children: Yes",
        "NO": "Children: No"
    }

    return " · ".join([
        str(sex).title(),
        household_labels.get(household, household),
        child_labels.get(str(children), f"Category {children}")
    ])

research_results["population_group_label"] = (
    research_results.apply(population_label, axis=1)
)

print(
    "ILOSTAT labels created:",
    research_results["population_group_label"].notna().sum()
)

# WHO — COVERAGE SOURCE METADATA
who_mask = (
    data_coverage["research_domain"].eq("HEALTH")
    & data_coverage["result_type"].isin([
        "indicator_coverage",
        "female_coverage"
    ])
    & data_coverage["source_system"].isna()
)

data_coverage.loc[who_mask, "source_system"] = "WHO"

print(f"WHO metadata updated: {who_mask.sum()} records")


# Reconcile standardized records with current source exports.
assert len(research_results) + len(data_coverage) == SOURCE_RECORDS, (
    "Record loss during standardization"
)

assert not research_results.empty
assert not data_coverage.empty

# Statistical p-values must be within [0, 1] when present.
for col in ["p_value", "p_value_per_1000"]:
    values = research_results[col].dropna()
    assert values.between(0, 1).all(), (
        f"Invalid statistical values in {col}"
    )

# Check classification.
classification = (
    all_results.groupby(
        ["research_domain", "result_type"]
    )
    .size()
    .reset_index(name="records")
)

display(classification)

print("STANDARDIZATION PASSED")
print(f"Research results : {len(research_results):,}")
print(f"Coverage records : {len(data_coverage):,}")
print(f"Total            : {len(research_results) + len(data_coverage):,}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# PUBLISH & VALIDATE DELTA TABLES
# ============================================================

# PURPOSE
# Publish standardized Analysis results for Semantic Model
# and Power BI.

# METHOD
# Convert validated pandas results into Spark DataFrames
# and refresh two dedicated Delta tables.

# SAFEGUARDS
# - Gold source tables are not modified.
# - Both outputs are validated before publication.
# - Preserve numeric precision and NULL values.
# - Validate published row counts.

from pyspark.sql import types as T

TARGETS = {
    "dbo.anl_research_results": research_results,
    "dbo.anl_data_coverage": data_coverage
}

def to_spark(frame):

    fields = []

    for col in frame.columns:

        if col in INTEGER_COLUMNS:
            dtype = T.LongType()

        elif col in FLOAT_COLUMNS:
            dtype = T.DoubleType()

        else:
            dtype = T.StringType()

        fields.append(
            T.StructField(col, dtype, True)
        )

    schema = T.StructType(fields)

    rows = []

    for row in frame.itertuples(index=False, name=None):

        values = []

        for col, value in zip(frame.columns, row):

            if pd.isna(value):
                values.append(None)

            elif col in INTEGER_COLUMNS:
                values.append(int(value))

            elif col in FLOAT_COLUMNS:
                values.append(float(value))

            else:
                values.append(str(value))

        rows.append(tuple(values))

    return spark.createDataFrame(rows, schema)

# Prepare and validate both datasets before writing.
prepared = {}

for table, frame in TARGETS.items():

    assert not frame.empty, f"Empty output: {table}"

    prepared[table] = to_spark(frame)

    assert prepared[table].count() == len(frame), (
        f"Preparation mismatch: {table}"
    )

# Publish validated outputs.
for table, df in prepared.items():

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )

    expected = len(TARGETS[table])
    actual = spark.table(table).count()

    assert actual == expected, (
        f"{table}: expected {expected}, found {actual}"
    )

    print(f"PASS | {table} | {actual:,} rows")

print("ANALYSIS RESULTS PUBLISHED")
print("Tables published : 2")

# Validate total published records dynamically.
published_total = sum(
    spark.table(table).count()
    for table in TARGETS
)

assert published_total == SOURCE_RECORDS, (
    f"Published {published_total}, expected {SOURCE_RECORDS}"
)

print(f"Total records    : {published_total:,}")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# SEMANTIC MODEL READINESS VALIDATION
# ============================================================

import json
import pandas as pd
import numpy as np

TABLES = {
    "research": "dbo.anl_research_results",
    "coverage": "dbo.anl_data_coverage"
}

checks = []
frames = {}

# ------------------------------------------------------------
# 1. INVENTORY & REQUIRED METADATA
# ------------------------------------------------------------

for kind, table in TABLES.items():

    assert spark.catalog.tableExists(table), f"Missing: {table}"

    df = spark.table(table).toPandas()
    frames[kind] = df

    required = [
        "research_domain",
        "result_type",
        "source_notebook_export",
        "metadata_json"
    ]

    missing = [c for c in required if c not in df.columns]

    assert not missing, f"{table}: missing columns {missing}"

    empty_metadata = df[
        ["research_domain", "result_type", "source_notebook_export"]
    ].isna().any(axis=1).sum()

    checks.append((
        table,
        len(df),
        len(df.columns),
        int(empty_metadata),
        "PASS" if len(df) > 0 and empty_metadata == 0 else "FAIL"
    ))

# ------------------------------------------------------------
# 2. RESULT CLASSIFICATION
# ------------------------------------------------------------

research = frames["research"]
coverage = frames["coverage"]

assert set(research["result_type"]).issubset(RESEARCH_TYPES)
assert set(coverage["result_type"]).issubset(COVERAGE_TYPES)

# ------------------------------------------------------------
# 3. STATISTICAL VALUE VALIDATION
# ------------------------------------------------------------

for col in ["p_value", "p_value_per_1000"]:

    if col in research.columns:

        values = pd.to_numeric(research[col], errors="coerce")

        invalid = values.notna() & ~values.between(0, 1)

        assert not invalid.any(), f"Invalid {col}"

for col in [
    "coefficient", "coefficient_per_1000",
    "std_error", "pearson_r", "spearman_r"
]:

    if col in research.columns:

        values = pd.to_numeric(research[col], errors="coerce")

        assert not np.isinf(values).any(), f"Infinite {col}"

for col in ["pearson_r", "spearman_r"]:

    if col in research.columns:

        values = pd.to_numeric(research[col], errors="coerce")

        assert values.dropna().between(-1, 1).all(), (
            f"Invalid correlation: {col}"
        )

# ------------------------------------------------------------
# 4. DUPLICATES & JSON METADATA
# ------------------------------------------------------------

for kind, df in frames.items():

    # Compare complete records, including serialized metadata.
    duplicates = df.astype("string").duplicated().sum()

    assert duplicates == 0, (
        f"{kind}: {duplicates} duplicate records"
    )

    invalid_json = 0

    for value in df["metadata_json"].dropna():

        try:
            parsed = json.loads(value)
            if not isinstance(parsed, dict):
                invalid_json += 1
        except (TypeError, ValueError):
            invalid_json += 1

    assert invalid_json == 0, (
        f"{kind}: {invalid_json} invalid metadata records"
    )

# ------------------------------------------------------------
# 5. FINAL REPORT
# ------------------------------------------------------------

validation_df = pd.DataFrame(
    checks,
    columns=[
        "table",
        "rows",
        "columns",
        "missing_required_metadata",
        "status"
    ]
)

display(validation_df)

print("SEMANTIC MODEL READINESS")
print(f"Research results : {len(research):,}")
print(f"Coverage records : {len(coverage):,}")
print(f"Total records    : {len(research) + len(coverage):,}")
print(f"Research domains : {research.research_domain.nunique()}")
print(f"Result types     : {pd.concat([research.result_type, coverage.result_type]).nunique()}")

if (validation_df["status"] == "PASS").all():
    print("STATUS: SEMANTIC DATA VALIDATION PASSED")
else:
    raise RuntimeError("Semantic data validation failed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
