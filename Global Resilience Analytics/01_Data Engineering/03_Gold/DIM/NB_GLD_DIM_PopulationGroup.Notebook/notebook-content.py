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

# ------------------------------------------------------------
# IMPORTS AND SETTINGS
# ------------------------------------------------------------

from functools import reduce

from pyspark.sql import functions as F
from delta.tables import DeltaTable


SOURCE_SCHEMA = "dbo_1"

TARGET_TABLE = (
    "dim_population_group"
)


SOURCE_TABLES = {
    "WHO":
        "silver_who",

    "FAOSTAT":
        "silver_faostat_food_security",

    "ILOSTAT":
        "silver_ilostat_parent_labour",

    "UNHCR":
        "silver_unhcr_refugee_demography",

    "IDMC":
        "silver_idmc_displacement_demography"
}


CANONICAL_COLUMNS = [
    "sex",
    "age_group",
    "wealth_quintile",
    "household_type",
    "children_category",
    "population_type"
]


def read_silver(source_system):

    return spark.table(
        f"{SOURCE_SCHEMA}."
        f"{SOURCE_TABLES[source_system]}"
    )


print(
    f"Source schema: {SOURCE_SCHEMA}"
)

print(
    f"Target table : dbo.{TARGET_TABLE}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# HELPER FUNCTIONS
# ------------------------------------------------------------

def normalize_text(expression):

    return (
        F.upper(
            F.regexp_replace(
                F.trim(
                    F.coalesce(
                        expression.cast("string"),
                        F.lit("TOTAL")
                    )
                ),
                r"[^A-Za-z0-9]+",
                "_"
            )
        )
    )


def total_value():

    return F.lit("TOTAL")


def first_existing_column(
    dataframe,
    candidates,
    required=True
):

    for candidate in candidates:

        if candidate in dataframe.columns:
            return candidate


    if required:

        raise ValueError(
            "None of the expected columns "
            f"{candidates} were found. "
            f"Available columns: {dataframe.columns}"
        )


    return None


def source_expression(
    dataframe,
    candidates,
    default_value="TOTAL",
    required=False
):

    column_name = first_existing_column(
        dataframe=dataframe,
        candidates=candidates,
        required=required
    )


    if column_name:

        return normalize_text(
            F.col(column_name)
        )


    return F.lit(default_value)


def build_group_frame(
    dataframe,
    source_system,
    sex_expression,
    age_expression,
    wealth_expression,
    household_expression,
    children_expression,
    population_expression
):

    return (
        dataframe

        .select(
            sex_expression.alias("sex"),

            age_expression.alias(
                "age_group"
            ),

            wealth_expression.alias(
                "wealth_quintile"
            ),

            household_expression.alias(
                "household_type"
            ),

            children_expression.alias(
                "children_category"
            ),

            population_expression.alias(
                "population_type"
            ),

            F.lit(source_system).alias(
                "source_system"
            )
        )

        .distinct()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD HEALTH AND FAMILY GROUPS
# ------------------------------------------------------------

# WHO
who_source_df = read_silver(
    "WHO"
)


who_groups_df = build_group_frame(
    dataframe=who_source_df,

    source_system="WHO",

    sex_expression=source_expression(
        who_source_df,
        ["sex"],
        required=True
    ),

    age_expression=source_expression(
        who_source_df,
        ["age_group"],
        required=True
    ),

    wealth_expression=source_expression(
        who_source_df,
        ["wealth_quintile"],
        required=True
    ),

    household_expression=total_value(),

    children_expression=total_value(),

    population_expression=F.lit(
        "GENERAL_POPULATION"
    )
)


# FAOSTAT
faostat_source_df = read_silver(
    "FAOSTAT"
)


faostat_population = F.upper(
    F.coalesce(
        F.col("population_group"),
        F.lit("Total population")
    )
)


faostat_groups_df = build_group_frame(
    dataframe=faostat_source_df,

    source_system="FAOSTAT",

    sex_expression=(
        F.when(
            faostat_population.contains(
                "FEMALE"
            ),
            F.lit("FEMALE")
        )
        .when(
            faostat_population.contains(
                "MALE"
            ),
            F.lit("MALE")
        )
        .otherwise(
            F.lit("TOTAL")
        )
    ),

    age_expression=(
        F.when(
            faostat_population.contains(
                "ADULT"
            ),
            F.lit("ADULT")
        )
        .otherwise(
            F.lit("TOTAL")
        )
    ),

    wealth_expression=total_value(),

    household_expression=total_value(),

    children_expression=total_value(),

    population_expression=normalize_text(
        F.col("population_group")
    )
)


# ILOSTAT
ilo_source_df = read_silver(
    "ILOSTAT"
)


ilo_groups_df = build_group_frame(
    dataframe=ilo_source_df,

    source_system="ILOSTAT",

    sex_expression=source_expression(
        ilo_source_df,
        [
            "sex",
            "sex_label",
            "classif1_label"
        ],
        required=True
    ),

    age_expression=F.lit(
        "WORKING_AGE_25_54"
    ),

    wealth_expression=total_value(),

    household_expression=source_expression(
        ilo_source_df,
        [
            "household_type",
            "household_type_label",
            "household_status"
        ],
        required=True
    ),

    children_expression=source_expression(
        ilo_source_df,
        [
            "children_category",
            "children_under_6",
            "child_status",
            "children_status"
        ],
        required=True
    ),

    population_expression=F.lit(
        "PARENT_LABOUR_CONTEXT"
    )
)


health_family_frames = [
    who_groups_df,
    faostat_groups_df,
    ilo_groups_df
]


print(
    "WHO groups     :",
    who_groups_df.count()
)

print(
    "FAOSTAT groups :",
    faostat_groups_df.count()
)

print(
    "ILOSTAT groups :",
    ilo_groups_df.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD DISPLACEMENT GROUPS
# ------------------------------------------------------------

import re


# ============================================================
# UNHCR
# Wide columns encode both sex and age:
# female_0_4, male_18_59, female_total, etc.
# ============================================================

def build_unhcr_groups():

    dataframe = read_silver(
        "UNHCR"
    )


    sex_age_pattern = re.compile(
        r"^(female|male)_"
        r"(0_4|5_11|12_17|18_59|60_plus|other|total)$",
        flags=re.IGNORECASE
    )


    groups = []


    for column_name in dataframe.columns:

        match = sex_age_pattern.match(
            column_name
        )


        if match:

            groups.append((
                match.group(1).upper(),
                match.group(2).upper()
            ))


    special_columns = {
        "children_0_17": (
            "TOTAL",
            "0_17"
        ),
        "working_age_18_59": (
            "TOTAL",
            "18_59"
        ),
        "population_total": (
            "TOTAL",
            "TOTAL"
        )
    }


    for column_name, group in (
        special_columns.items()
    ):

        if column_name in dataframe.columns:

            groups.append(group)


    groups = sorted(
        set(groups)
    )


    if not groups:

        raise ValueError(
            "UNHCR: no supported demographic "
            "measure columns found. "
            f"Available columns: {dataframe.columns}"
        )


    demographic_df = spark.createDataFrame(
        groups,
        [
            "sex",
            "age_group"
        ]
    )


    population_types_df = (
        dataframe

        .select(
            normalize_text(
                F.col("population_type")
            ).alias("population_type")
        )

        .filter(
            F.col("population_type")
            .isNotNull()
        )

        .distinct()
    )


    return (
        demographic_df

        .crossJoin(
            population_types_df
        )

        .withColumn(
            "wealth_quintile",
            total_value()
        )

        .withColumn(
            "household_type",
            total_value()
        )

        .withColumn(
            "children_category",
            total_value()
        )

        .withColumn(
            "source_system",
            F.lit("UNHCR")
        )

        .select(
            "sex",
            "age_group",
            "wealth_quintile",
            "household_type",
            "children_category",
            "population_type",
            "source_system"
        )

        .distinct()
    )


# ============================================================
# IDMC
# Sex is a row-level dimension.
# Age groups are stored in wide measure columns.
# ============================================================

def build_idmc_groups():

    dataframe = read_silver(
        "IDMC"
    )


    required_columns = {
        "sex",
        "cause"
    }


    missing_columns = (
        required_columns
        - set(dataframe.columns)
    )


    if missing_columns:

        raise ValueError(
            "IDMC missing required columns: "
            f"{sorted(missing_columns)}. "
            f"Available columns: {dataframe.columns}"
        )


    age_pattern = re.compile(
        r"^age_"
        r"(0_4|5_11|12_17|18_59|60_plus)$",
        flags=re.IGNORECASE
    )


    age_groups = []


    for column_name in dataframe.columns:

        match = age_pattern.match(
            column_name
        )


        if match:

            age_groups.append(
                match.group(1).upper()
            )


    # Total displaced population is an observation
    # without an age breakdown.
    if "displaced_population" in dataframe.columns:

        age_groups.append("TOTAL")


    age_groups = sorted(
        set(age_groups)
    )


    if not age_groups:

        raise ValueError(
            "IDMC: no supported age measure "
            "columns found. "
            f"Available columns: {dataframe.columns}"
        )


    age_df = spark.createDataFrame(
        [
            (age_group,)
            for age_group in age_groups
        ],
        ["age_group"]
    )


    sex_cause_df = (
    dataframe

    .select(
        F.when(
            normalize_text(
                F.col("sex")
            ).isin(
                "BOTH_SEXES",
                "BOTH_SEX",
                "ALL_SEXES"
            ),
            F.lit("TOTAL")
        )
        .otherwise(
            normalize_text(
                F.col("sex")
            )
        )
        .alias("sex"),

        normalize_text(
            F.col("cause")
        )
        .alias("cause")
    )

    .filter(
        F.col("sex").isNotNull()
    )

    .distinct()
)


    return (
        sex_cause_df

        .crossJoin(
            age_df
        )

        .withColumn(
            "wealth_quintile",
            total_value()
        )

        .withColumn(
            "household_type",
            total_value()
        )

        .withColumn(
            "children_category",
            total_value()
        )

        .withColumn(
            "population_type",

            F.concat(
                F.lit("IDMC_"),
                F.col("cause"),
                F.lit("_DISPLACED_POPULATION")
            )
        )

        .withColumn(
            "source_system",
            F.lit("IDMC")
        )

        .select(
            "sex",
            "age_group",
            "wealth_quintile",
            "household_type",
            "children_category",
            "population_type",
            "source_system"
        )

        .distinct()
    )


unhcr_groups_df = (
    build_unhcr_groups()
)


idmc_groups_df = (
    build_idmc_groups()
)


displacement_frames = [
    unhcr_groups_df,
    idmc_groups_df
]


print(
    "UNHCR groups:",
    unhcr_groups_df.count()
)

print(
    "IDMC groups :",
    idmc_groups_df.count()
)


print("UNHCR sample:")

display(
    unhcr_groups_df
    .orderBy(
        "population_type",
        "sex",
        "age_group"
    )
)


print("IDMC sample:")

display(
    idmc_groups_df
    .orderBy(
        "population_type",
        "sex",
        "age_group"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD DIMENSION
# ------------------------------------------------------------

all_group_frames = (
    health_family_frames
    +
    displacement_frames
)


combined_groups_df = reduce(
    lambda left, right:
        left.unionByName(right),
    all_group_frames
)


group_signature = F.concat_ws(
    "||",
    *[
        F.col(column_name)
        for column_name
        in CANONICAL_COLUMNS
    ]
)


dim_population_group_df = (
    combined_groups_df

    .groupBy(
        *CANONICAL_COLUMNS
    )

    .agg(
        F.concat_ws(
            ",",
            F.array_sort(
                F.collect_set(
                    "source_system"
                )
            )
        ).alias("source_systems")
    )

    .withColumn(
        "population_group_key",

        F.concat(
            F.lit("PG_"),

            F.upper(
                F.substring(
                    F.sha2(
                        group_signature,
                        256
                    ),
                    1,
                    20
                )
            )
        )
    )

    .withColumn(
        "population_group_name",

        F.concat_ws(
            " | ",
            *[
                F.col(column_name)
                for column_name
                in CANONICAL_COLUMNS
            ]
        )
    )

    .withColumn(
        "is_total_group",

        reduce(
            lambda left, right:
                left & right,

            [
                F.col(column_name)
                == "TOTAL"

                for column_name in [
                    "sex",
                    "age_group",
                    "wealth_quintile",
                    "household_type",
                    "children_category"
                ]
            ]
        )
    )

    .withColumn(
        "is_female",
        F.col("sex") == "FEMALE"
    )

    .withColumn(
        "is_male",
        F.col("sex") == "MALE"
    )

    .withColumn(
        "_classification_text",

        F.upper(
            F.concat_ws(
                " ",
                "age_group",
                "household_type",
                "children_category",
                "population_type"
            )
        )
    )

    .withColumn(
        "is_child_related",

        F.col(
            "_classification_text"
        ).rlike(
            r"CHILD|UNDER|Y_LT|D_LE|AGE_0"
        )
    )

    .withColumn(
        "is_parent_related",

        F.col(
            "_classification_text"
        ).rlike(
            r"PARENT|CHILDREN|CHILD"
        )
    )

    .drop(
        "_classification_text"
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
    )

    .select(
        "population_group_key",
        "population_group_name",

        *CANONICAL_COLUMNS,

        "is_total_group",
        "is_female",
        "is_male",
        "is_child_related",
        "is_parent_related",

        "source_systems",
        "created_at_utc"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE, SAVE AND SUMMARIZE
# ------------------------------------------------------------

validation = (
    dim_population_group_df

    .agg(
        F.count("*")
            .alias("rows"),

        F.countDistinct(
            "population_group_key"
        ).alias("unique_keys"),

        F.sum(
            F.when(
                F.col(
                    "population_group_key"
                ).isNull(),
                1
            ).otherwise(0)
        ).alias("null_keys"),

        F.sum(
            F.when(
                F.col(
                    "population_group_name"
                ).isNull(),
                1
            ).otherwise(0)
        ).alias("null_names"),

        F.sum(
            F.col("is_total_group")
            .cast("int")
        ).alias("total_groups"),

        F.sum(
            F.col("is_parent_related")
            .cast("int")
        ).alias("parent_groups"),

        F.sum(
            F.col("is_child_related")
            .cast("int")
        ).alias("child_groups")
    )

    .first()
)


if validation["rows"] == 0:
    raise ValueError(
        "Population-group dimension is empty"
    )

if (
    validation["rows"]
    != validation["unique_keys"]
):
    raise ValueError(
        "Duplicate population-group keys found"
    )

if (
    validation["null_keys"]
    or validation["null_names"]
):
    raise ValueError(
        "Incomplete population-group records found"
    )


display(
    dim_population_group_df

    .groupBy(
        "sex",
        "is_child_related",
        "is_parent_related"
    )

    .agg(
        F.count("*").alias("groups")
    )

    .orderBy(
        "sex",
        "is_child_related",
        "is_parent_related"
    )
)



TARGET_TABLE = "dbo.dim_population_group"

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        dim_population_group_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_population_group_df.alias("s"),
            "t.population_group_key = s.population_group_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source population groups exist
missing_rows = (
    dim_population_group_df
    .select("population_group_key")
    .join(
        spark.table(TARGET_TABLE)
        .select("population_group_key"),
        "population_group_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} population groups missing after MERGE"
    )

saved_rows = spark.table(TARGET_TABLE).count()

print("DIM POPULATION GROUP MERGED")
print(f"Target         : {TARGET_TABLE}")
print(f"Groups         : {saved_rows:,}")
print(f"Total groups   : {validation['total_groups']:,}")
print(f"Parent-related : {validation['parent_groups']:,}")
print(f"Child-related  : {validation['child_groups']:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
