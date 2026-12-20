# Global Resilience Analytics

**Conflict, Family Resilience & Fertility**

An end-to-end data engineering and analytics project built on Microsoft Fabric. It investigates how armed conflict, forced displacement, socioeconomic instability, living conditions, women's health and family support relate to fertility outcomes and to the conditions in which families can have and raise children.

> **Important:** All findings are observational, country-level statistical associations. They do not establish causality, and total fertility rates do not measure fertility intentions or postponement.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Research Questions](#research-questions)
- [Architecture](#architecture)
- [Data Sources](#data-sources)
- [Gold Layer](#gold-layer)
- [Analysis Layer](#analysis-layer)
- [Power BI Report](#power-bi-report)
- [Orchestration](#orchestration)
- [Data Quality & Validation](#data-quality--validation)
- [Key Findings](#key-findings)
- [Methodological Limitations](#methodological-limitations)
- [Repository Structure](#repository-structure)
- [Reproducing the Project](#reproducing-the-project)
- [Technology Stack](#technology-stack)
- [Author](#author)

---

## Project Overview

Global Resilience Analytics combines ten international datasets into a governed lakehouse and a research-oriented analytical layer. The project covers:

- A **Medallion architecture** (Bronze, Silver, Gold, Analysis) implemented with PySpark and Delta Lake.
- A **Gold layer** of 21 tables (7 dimensions, 14 facts) with documented grain and Delta `MERGE` loads.
- **Statistical analysis notebooks** covering correlations, fixed-effects regressions, temporal lags, sensitivity analysis and integrated pathway models.
- A **Direct Lake semantic model** and an interactive **Power BI report** with documentation pages.
- **Automated orchestration** through Fabric notebooks and a Data Pipeline.

The project is designed to prioritize analytical correctness and transparency over breadth: indicator definitions, units, population groups and temporal alignment are preserved rather than harmonized away.

## Research Questions

1. How is armed conflict intensity associated with fertility, immediately and with delay?
2. How do internal and international forced displacement relate to fertility, and does the geographic perspective (country of origin vs. country of asylum) matter?
3. How are women's health and reproductive health indicators related to destabilization and fertility?
4. How do economic conditions, housing affordability and food security relate to fertility?
5. How do parental employment, care policies and child social protection relate to fertility?
6. Which relationships remain after accounting for country and year effects, and how sensitive are they to measurement choices?

Not every analysis requires every source. Each research question uses its own analytical sample, and complete cross-source overlap is deliberately not required.

---

## Architecture

```mermaid
flowchart LR
    A[Source datasets] --> B[Bronze<br/>raw ingestion]
    B --> C[Silver<br/>standardized data]
    C --> D[Gold<br/>facts and dimensions]
    D --> E[Analysis<br/>statistical notebooks]
    E --> F[Semantic model<br/>Direct Lake]
    F --> G[Power BI report]
```

| Layer | Responsibility |
|---|---|
| **Bronze** | Ingestion, source snapshots, technical metadata and source lineage |
| **Silver** | Cleaning, standardization, country and indicator mappings, demographic normalization |
| **Gold** | Dimensions, facts, stable business grain, relationships, `MERGE` loads and validation |
| **Analysis** | Country-year analytical samples, correlations, regressions, lag and sensitivity analysis |
| **Semantic model** | Curated analytical results and selected Gold tables with relationships and DAX measures |
| **Report** | Interactive visualization, methodology and documentation |

---

## Data Sources

| Provider | Research area | Data used |
|---|---|---|
| World Bank | Fertility and socioeconomic context | Total fertility rate, GDP per capita, inflation, unemployment, population, urbanization, health and military expenditure |
| UCDP | Armed conflict | Conflict events, actors and fatalities |
| IDMC | Internal displacement | Conflict- and disaster-related displacement stocks and new displacements |
| UNHCR | Forced displacement | Refugees, asylum seekers and related populations by origin and asylum country |
| WHO | Health | Maternal, reproductive, child and general health indicators |
| FAOSTAT | Food security | Food insecurity and undernourishment indicators |
| ILOSTAT | Parental employment | Labour-force participation by sex, household type and children |
| ILO Care | Family policy | Leave, care and related policy indicators |
| UN-Habitat | Housing | Informal settlements and housing cost overburden |
| UNICEF | Child social protection | Child social protection coverage |

Each provider has its own methodology, geography and licensing terms. Review the terms of use of every source before redistributing any data. This repository contains code and Fabric items, not the underlying datasets.

---

## Gold Layer

The Gold layer contains **21 tables and 297 columns**.

**Dimensions (7):** `dim_country`, `dim_date`, `dim_entity`, `dim_indicator`, `dim_population_group`, `dim_conflict_actor`, `dim_source`

**Facts (14):**

| Table | Source | Grain |
|---|---|---|
| `fact_fertility` | World Bank | entity + year + indicator |
| `fact_country_context` | World Bank | entity + year + indicator |
| `fact_health` | WHO | entity + year + indicator + population group |
| `fact_conflict_event` | UCDP | one conflict event |
| `fact_conflict_country_year` | UCDP | entity + year |
| `fact_internal_displacement_country_year` | IDMC | entity + year |
| `fact_internal_displacement_demography` | IDMC | entity + year + population group |
| `fact_forced_displacement_corridor` | UNHCR | origin + asylum + year |
| `fact_forced_displacement_demography` | UNHCR | origin + asylum + year + population group |
| `fact_food_security` | FAOSTAT | entity + period + indicator + population group |
| `fact_parent_labour` | ILOSTAT | entity + year + indicator + population group |
| `fact_care_policy` | ILO Care | entity + reference year + indicator + value |
| `fact_housing` | UN-Habitat | geography + year + indicator + affordability threshold |
| `fact_child_social_protection` | UNICEF | entity + year + indicator |

### Design decisions

- **`dim_country` and `dim_entity` are not interchangeable.** `dim_entity` also holds historical countries and regional or income aggregates, which are excluded from country-level analytical samples.
- **Historical geography is preserved** and is not automatically mapped to modern countries.
- **Missing values stay missing.** `NULL` is never converted to `0`; absence of a conflict record is not treated as absence of conflict.
- **Stocks and flows are kept apart**, as are refugees, asylum seekers, origin and asylum perspectives.
- **Multi-year FAOSTAT periods are not expanded** into artificial annual observations.
- **Demographic totals are never summed with their subgroups.**
- **Gold loads use Delta `MERGE`**, not overwrite.

---

## Analysis Layer

| Notebook | Purpose |
|---|---|
| `NB_ANL_Coverage` | Domain, temporal and cross-domain data availability |
| `NB_ANL_Panel` | Reusable country-year foundation with calendar-year lags |
| `NB_ANL_ConflictFertility` | Conflict intensity and fertility, including event-aligned fertility dynamics |
| `NB_ANL_DisplacementFertility` | Internal and international displacement and fertility, with population-normalized sensitivity |
| `NB_ANL_HealthFertility` | Destabilization, WHO health indicators and fertility |
| `NB_ANL_LivingConditionsFertility` | Economic, housing and food-security conditions |
| `NB_ANL_FamilySupportFertility` | Parental employment, care policies and child social protection |
| `NB_ANL_IntegratedAnalysis` | Direct pathways and economic interaction models |
| `NB_ANL_Results_Publish` | Validates exports and publishes two Delta tables for reporting |

### Methods

- Pearson and Spearman correlations.
- Country and year fixed-effects OLS with country-clustered standard errors.
- Calendar-year exposure lags (0, 1, 3 and 5 years, depending on the notebook), matched on actual years rather than row order.
- Event-aligned fertility trajectories (available and balanced samples) and before/after trend comparison.
- Displacement per 1,000 population as a sensitivity specification.
- Interaction models between destabilization measures and GDP per capita.
- Approximate 95% confidence intervals (coefficient ± 1.96 × standard error) for reporting.

### Published analysis tables

| Table | Content |
|---|---|
| `anl_research_results` | Correlations, regression estimates, sensitivity results, pathways, interactions and fertility dynamics |
| `anl_data_coverage` | Indicator, demographic, temporal and policy coverage records |

Record counts change when models or sources are updated. Publishing validates completeness dynamically rather than against fixed counts.

---

## Power BI Report

The report (`RPT_GlobalResilienceAnalytics`) reads from the `SM_GlobalResilienceAnalytics` semantic model.

| Section | Pages |
|---|---|
| Navigation | Navigation and About the Project |
| Explore | Research Overview, Data Coverage, Indicator Details (drillthrough), Country Explorer |
| Findings | Conflict & Fertility, Forced Displacement, Women's Health & Fertility, Living Conditions & Fertility, Family Support & Fertility, Integrated Findings |
| Evidence | Evidence & Robustness, Research Conclusions |
| Documentation | Research Methodology, Data Sources & Lineage, Glossary |

Notable report features:

- Drillthrough from data coverage to indicator details, with back and reset-filter buttons.
- Country Explorer with an All Countries / Compare Countries mode switch and a coverage map.
- Regression estimates with confidence intervals and population-normalized sensitivity views.
- Explanatory text, tooltips and methodological notes on every analytical page.

Statistical coefficients, p-values and correlations are never summed or averaged across incompatible models.

---

## Orchestration

A Fabric Data Pipeline (`PL_GlobalResilience_Load_All`) runs four master notebooks in sequence:

| Order | Notebook | Scope |
|---|---|---|
| 1 | `NB_BRZ_Load_All` | Bronze ingestion |
| 2 | `NB_SLV_Load_All` | Silver standardization |
| 3 | `NB_GLD_Load_All` | Gold dimensions and facts |
| 4 | `NB_ANL_Load_All` | Analysis notebooks and publishing |

- Child notebooks run sequentially with `notebookutils.notebook.run()` to remain capacity-friendly.
- Within the Gold and Analysis masters, an independent notebook continues after another fails; dependent notebooks are marked `SKIPPED`.
- Gold's source registry runs only after all facts succeed, and Analysis publishing runs only after all export-producing notebooks succeed.
- Pipeline activities use **On completion** dependencies so later stages can still run after an upstream failure.

**Refresh limitation:** because later stages can run after an upstream failure, a technically successful run does not guarantee that every source was refreshed in the same cycle. Check the monitoring view for failed activities.

---

## Data Quality & Validation

- **Gold validation:** table inventory, column count, business-grain uniqueness, key completeness, referential integrity of non-null keys, and UCDP event and fatality reconciliation.
- **Semantic grain checks** for UNHCR, FAOSTAT and housing tables.
- **Analysis publishing:** export completeness, result classification, statistical range checks (p-values, correlations), duplicate detection, JSON metadata validity and published row-count reconciliation.

Automated validation supports consistency but does not independently establish the scientific validity of every source indicator or model.

---

## Key Findings

*Based on the current version of the analysis. Results can change when sources or specifications are updated.*

- **Armed conflict.** Conflict fatalities show positive pooled correlations with fertility (r ≈ 0.22), but the country and year fixed-effects estimates are not statistically significant at the 5% level across the tested lags. Fertility declines before and after high-intensity conflict years, and the average annual rate of decline is similar before and after (about −0.065 births per woman per year).
- **Forced displacement.** Associations depend on displacement type and geographic perspective. Asylum-seeker measures are negatively associated with fertility in countries of origin and positively associated in countries of asylum, and these patterns persist after population normalization. Some short-term disaster-displacement associations do not survive normalization.
- **Living conditions and integration.** Conflict intensity is negatively associated with GDP per capita in the integrated models, and housing cost overburden shows a negative same-year association with fertility in a limited country sample. The displacement-to-housing pathway could not be estimated because overlapping observations covered a single country.
- **Family support.** Child social protection coverage shows a moderate negative cross-sectional correlation with fertility (2024, 182 countries). Parental employment associations differ across household and demographic groups.

These are exploratory associations. Many models were estimated, so isolated significant results should be interpreted cautiously.

---

## Methodological Limitations

- Findings are observational; they do not identify causal effects, mediation or moderation.
- Country-level associations cannot be interpreted as individual reproductive decisions.
- Total fertility rate measures observed fertility, not fertility intentions, and cannot establish postponement or recovery on its own.
- Indicators differ in definitions, units, geography and reporting periods; models use different samples, so coefficients are not directly comparable across models.
- Conflict "high-intensity years" are not conflict onsets or endings, and overlapping event windows are not independent.
- Reference years for policy indicators do not imply a policy remained in force afterward.
- Multiple statistical comparisons increase the chance of spurious findings.
- Averaging country fertility rates is not a population-weighted global fertility rate.

---

## Repository Structure

The repository stores Fabric items through Fabric Git integration (branch `main`). Items are organized to mirror the workspace folders:

```text
Global Resilience Analytics/
├── 01_Data Engineering/
│   ├── 01_Bronze/            # ingestion notebooks
│   ├── 02_Silver/            # standardization notebooks
│   ├── 03_Gold/              # dimension and fact notebooks
│   └── 04_Orchestrations/    # NB_*_Load_All notebooks and pipeline
└── 02_Data Analytics/
    ├── 05_Analysis/          # analysis and publishing notebooks
    ├── 06_Semantic Model/    # SM_GlobalResilienceAnalytics
    └── 07_Report/            # RPT_GlobalResilienceAnalytics
```

Fabric notebook exports contain `.platform` and `notebook-content.py` files. Verify the exact folder layout against the repository contents.

Git stores code and supported Fabric artifacts. It is **not** a backup of Delta data held in the lakehouses.

---

## Reproducing the Project

**Prerequisites**

- A Microsoft Fabric workspace with capacity for Spark notebooks and Power BI.
- Lakehouses for Bronze, Silver and Gold (the Gold lakehouse also hosts the published analysis tables).
- Access to the public source datasets listed above.

**Steps**

1. Connect a Fabric workspace to this repository (Workspace settings → Git integration).
2. Attach the correct default lakehouse to each notebook, and confirm schema names (for example `dbo` for Gold tables and `dbo_1` for Silver shortcuts).
3. Run `NB_BRZ_Load_All`, `NB_SLV_Load_All`, `NB_GLD_Load_All` and `NB_ANL_Load_All`, or run the pipeline.
4. Confirm the two published analysis tables exist (`anl_research_results`, `anl_data_coverage`).
5. Open the semantic model and report, and confirm table relationships and measures.

Source data change over time, so repeated runs may not reproduce earlier results exactly. For strict reproducibility, pin source snapshots, code versions and parameters.

---

## Technology Stack

Microsoft Fabric · OneLake · Lakehouse · Delta Lake · PySpark · Python (pandas, SciPy, statsmodels) · Power BI · DAX · Direct Lake · Fabric Data Pipelines · GitHub

---

## Author

**Veronika Hrudzynska**

- GitHub: [NikaHrudzynska](https://github.com/NikaHrudzynska)
- LinkedIn: [Veronika Hrudzynska](https://www.linkedin.com/in/veronika-hrudzynska-b00201223/)

## Acknowledgements

Data are provided by the World Bank, UCDP, IDMC, UNHCR, WHO, FAO, ILO, UN-Habitat and UNICEF. These organizations are not responsible for the analysis or interpretations presented here.
