# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "",
# META       "default_lakehouse_workspace_id": "",
# META       "known_lakehouses": []
# META     }
# META   }
# META }

# CELL ********************

# Питання на які відповідатимуть фінальні показники при розрахунку

Які фактори мають самостійний зв’язок із фертильністю?
Які комбінації тиску мають найбільше значення?
Через які медіатори діє conflict/displacement?
Які policies та capacities пом’якшують негативні зв’язки?
Чи спостерігається відкладення births із подальшим rebound?
Чи вплив короткостроковий, накопичуваний або стійкий?
Чи відрізняються patterns між регіонами, income groups і conflict contexts?

Project version: 0.1

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

03_Gold
│
├── 00_Orchestration
│   └── NB_GLD_00_Load_All
│
├── 01_Dimensions
│   ├── NB_GLD_DIM_01_Country
│   ├── NB_GLD_DIM_02_Date
│   ├── NB_GLD_DIM_03_Indicator
│   ├── NB_GLD_DIM_04_Entity
│   ├── NB_GLD_DIM_05_ConflictActor
│   └── NB_GLD_DIM_06_PopulationGroup
│
├── 02_Facts
│   ├── NB_GLD_FACT_01_Fertility
│   ├── NB_GLD_FACT_02_Health
│   ├── NB_GLD_FACT_03_Economy
│   ├── NB_GLD_FACT_04_Demography
│   ├── NB_GLD_FACT_05_ConflictEvent
│   ├── NB_GLD_FACT_06_ConflictCountryYear
│   ├── NB_GLD_FACT_07_DisplacementCountryYear
│   ├── NB_GLD_FACT_08_DisplacementDemography
│   ├── NB_GLD_FACT_09_RefugeeCorridor
│   ├── NB_GLD_FACT_10_Housing
│   ├── NB_GLD_FACT_11_FoodSecurity
│   ├── NB_GLD_FACT_12_ParentLabour
│   ├── NB_GLD_FACT_13_FamilyPolicy
│   └── NB_GLD_FACT_14_ChildSocialProtection
│
├── 03_Coverage
│   ├── NB_GLD_COV_01_Source
│   ├── NB_GLD_COV_02_Country
│   ├── NB_GLD_COV_03_CountryYear
│   ├── NB_GLD_COV_04_Pairwise
│   ├── NB_GLD_COV_05_Model
│   └── NB_GLD_COV_06_Pathway
│
│# для мого конкретного проєкту marts практично необхідні, 
│# тому що мої FACT-и мають різний grain, 
│# різну часову структуру і різні population breakdowns. 
│# Без marts кожен correlation/regression notebook мусив би заново вирішувати 
│# ті самі складні joins і transformations.
│
├── 04_Marts
   ├── NB_GLD_MART_01_FertilityCountryYear # Які фактори потенційно пов'язані з фертильністю в кожній країні та році?
   ├── NB_GLD_MART_02_FamilyCapacity # Які соціально-економічні умови підтримують або ускладнюють народження та виховання дітей?
   ├── NB_GLD_MART_03_ConflictDisplacement # Як конфлікт і переміщення населення формують умови для народження дітей?
   


# Приклад:

dim_country
Poland | POL | 616 | Europe | High income


fact_fertility
POL | 2020 | total_fertility_rate | 1.xx

fact_conflict_country_year
POL | 2020 | events | deaths | ...

fact_housing
POL | 2020 | SLUM_INFORMAL | ...

fact_parent_labour
POL | 2020 | Female | Couple with children | Yes | ...


mart_fertility_country_year

POL | 2020 |
fertility |
conflict |
housing |
female_with_children_lfpr |
food_insecurity |
...


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

PowerBI не має бути основним statistical engine, 
PowerBI просто читає analysis table без rerun statistical model при кожному кліку.

# Folder Analysis зберігатиме фінальні таблиці в Gold але нотбуки будуть створені
# в окремій папці та не будуть приєдані до Gold лейкхауз:

01_Bronze
02_Silver
03_Gold
04_Analysis 
    ├── NB_GLD_ANALYSIS_01_Correlations # Які фактори статистично пов'язані з фертильністю, народжуваністю та репродуктивною спроможністю?
    ├── NB_GLD_ANALYSIS_02_Multifactor # Які фактори залишаються важливими для пояснення фертильності після врахування інших факторів?
    ├── NB_GLD_ANALYSIS_03_Pathways # Через які механізми конфлікт, переміщення населення, житло, продовольча безпека, праця батьків та сімейна політика можуть впливати на фертильність?
    └── NB_GLD_ANLYSIS_Load_All
05_Orchestration
06_SemanticModel
07_Report


# Analysis pозраховуватиме:

Pearson correlation
Spearman correlation
lagged correlations
panel regressions
country fixed effects
year fixed effects
multifactor regressions
interaction effects
mediation
confidence intervals
p-values
event-study coefficients

# Приклад, розраховується десятки разів, не варто реалізовувати в DAX:
fertility_it
=
β1 conflict_it
+ β2 displacement_it
+ β3 housing_it
+ β4 food_it
+ country FE
+ year FE

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MART vs ANALYSIS

Mart містить features:

motherhood_lfpr_gap = 5.7
conflict_deaths_3y = 240
idp_per_1000 = 18.4
housing_pressure = 22.1

Analysis містить statistical results:

Pearson r = -0.34
β_conflict = -0.08
p = 0.012
indirect_effect = -0.05

# Тому MART = Gold ; Analysis = downstream

Для мого проєкту фактично необхідні через:

10 платформ;
різні grains;
event-level conflict;
country-year fertility;
3-year FAOSTAT periods;
selected-year policies;
parent/children breakdowns;
origin/host displacement;
30% vs 40% housing thresholds;
лаги;
cumulative exposure;
десятки repeated correlations/regressions.

Без marts transformation logic почне повторюватися в кожному Analysis notebook.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

DIM = reusable descriptors
FACT = reusable observations
MART = reusable research features
ANALYSIS = statistical conclusions

# І саме MART є мостом між правильно нормалізованою Gold-моделлю 
# та моїм нестандартним статистичним дослідженням, 
# де різні моделі використовують різні набори показників, країни, роки й лаги.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
