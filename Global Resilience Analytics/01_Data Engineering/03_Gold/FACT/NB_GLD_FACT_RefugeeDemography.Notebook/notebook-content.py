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
# SETTINGS AND READ
# ------------------------------------------------------------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

SOURCE_TABLE = "dbo_1.silver_unhcr_refugee_demography"
TARGET_TABLE = "dbo.fact_forced_displacement_demography"

SPECIAL_CODES = ["UNK", "XXA"]

MEASURES = [
    f"{sex}_{age}"
    for sex in ["female", "male"]
    for age in [
        "0_4", "5_11", "12_17",
        "18_59", "60_plus", "total"
    ]
] + [
    "children_0_17",
    "working_age_18_59",
    "population_total"
]

source_df = spark.table(SOURCE_TABLE)

entity_df = (
    spark.table("dbo.dim_entity")
    .select("entity_code", "entity_key")
    .distinct()
)

date_df = (
    spark.table("dbo.dim_date")
    .select("year", "year_key")
    .distinct()
)

population_df = (
    spark.table("dbo.dim_population_group")
    .select(
        "population_group_key",
        "sex", "age_group", "wealth_quintile",
        "household_type", "children_category",
        "population_type"
    )
    .distinct()
)

required = {
    "origin_iso3", "asylum_iso3",
    "year", "population_type",
    "source", "dataset", "run_id",
    *MEASURES
}

missing = required - set(source_df.columns)

if missing:
    raise ValueError(f"Missing UNHCR columns: {sorted(missing)}")

print(f"Source : {SOURCE_TABLE}")
print(f"Target : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD REFUGEE DEMOGRAPHY FACT
# ------------------------------------------------------------

def norm(c):
    return F.upper(
        F.regexp_replace(
            F.trim(F.col(c).cast("string")),
            r"[^A-Za-z0-9]+", "_"
        )
    )


def canonical(c):
    return F.when(
        F.col(c) == "TIB",
        F.lit("HIST_TBT")
    ).otherwise(F.col(c))


measure_specs = []

for c in MEASURES:

    if c.startswith(("female_", "male_")):
        sex, age = c.split("_", 1)
        sex, age = sex.upper(), age.upper()

    else:
        sex = "TOTAL"
        age = {
            "children_0_17": "0_17",
            "working_age_18_59": "18_59",
            "population_total": "TOTAL"
        }[c]

    measure_specs.append(
        F.struct(
            F.lit(sex).alias("sex"),
            F.lit(age).alias("age_group"),
            F.col(c).cast("long").alias("value")
        )
    )


prepared_df = (
    source_df

    .select(
        norm("origin_iso3").alias("origin_iso3"),
        norm("asylum_iso3").alias("asylum_iso3"),
        F.col("year").cast("int").alias("year"),
        norm("population_type").alias("population_type"),

        F.array(*measure_specs).alias("observations"),

        F.col("source").alias("source_system"),
        F.col("dataset").alias("source_dataset"),
        F.col("run_id").alias("source_run_id")
    )

    .withColumn("observation", F.explode("observations"))

    .select(
        "origin_iso3", "asylum_iso3",
        "year", "population_type",

        F.col("observation.sex").alias("sex"),
        F.col("observation.age_group").alias("age_group"),
        F.col("observation.value").alias("value"),

        "source_system",
        "source_dataset",
        "source_run_id"
    )

    .filter(F.col("value").isNotNull())

    .withColumn("wealth_quintile", F.lit("TOTAL"))
    .withColumn("household_type", F.lit("TOTAL"))
    .withColumn("children_category", F.lit("TOTAL"))

    .withColumn(
        "origin_entity_code",
        canonical("origin_iso3")
    )

    .withColumn(
        "asylum_entity_code",
        canonical("asylum_iso3")
    )
)


origin_df = entity_df.select(
    F.col("entity_code").alias("origin_entity_code"),
    F.col("entity_key").alias("origin_entity_key")
)

asylum_df = entity_df.select(
    F.col("entity_code").alias("asylum_entity_code"),
    F.col("entity_key").alias("asylum_entity_key")
)

population_keys = [
    "sex", "age_group", "wealth_quintile",
    "household_type", "children_category",
    "population_type"
]


fact_refugee_demography_df = (
    prepared_df

    .join(F.broadcast(origin_df), "origin_entity_code", "left")
    .join(F.broadcast(asylum_df), "asylum_entity_code", "left")
    .join(F.broadcast(date_df), "year", "left")
    .join(F.broadcast(population_df), population_keys, "left")

    .withColumn(
        "fact_key",
        F.concat_ws(
            "::",
            F.lit("FRD"),
            "origin_iso3",
            "asylum_iso3",
            F.col("year").cast("string"),
            "population_group_key"
        )
    )

    .withColumn("created_at_utc", F.current_timestamp())

    .select(
        "fact_key",

        "origin_iso3",
        "asylum_iso3",

        "origin_entity_key",
        "asylum_entity_key",

        "year_key",
        "population_group_key",

        "value",

        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)


source_rows = prepared_df.count()
fact_rows = fact_refugee_demography_df.count()

print(f"Eligible observations : {source_rows:,}")
print(f"Fact observations     : {fact_rows:,}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

invalid_geo = (
    (
        F.col("origin_entity_key").isNull()
        & ~F.col("origin_iso3").isin(SPECIAL_CODES)
    )
    |
    (
        F.col("asylum_entity_key").isNull()
        & ~F.col("asylum_iso3").isin(SPECIAL_CODES)
    )
)

validation = (
    fact_refugee_demography_df

    .agg(
        F.count("*").alias("rows"),

        F.countDistinct("fact_key").alias("grain"),

        F.countDistinct("origin_iso3").alias("origins"),
        F.countDistinct("asylum_iso3").alias("destinations"),

        F.countDistinct("population_group_key").alias("groups"),

        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),

        F.sum(
            F.when(invalid_geo, 1).otherwise(0)
        ).alias("invalid_geo"),

        F.sum(
            F.when(
                F.col("year_key").isNull()
                | F.col("population_group_key").isNull()
                | F.col("origin_iso3").isNull()
                | F.col("asylum_iso3").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_keys"),

        F.sum(
            F.when(F.col("value") < 0, 1).otherwise(0)
        ).alias("negative_values")
    )

    .first()
)


checks = {
    "empty fact": validation["rows"] == 0,
    "row count mismatch": validation["rows"] != source_rows,
    "duplicate corridor-demography grain":
        validation["rows"] != validation["grain"],
    "unmatched geography": validation["invalid_geo"] > 0,
    "missing dimension keys": validation["missing_keys"] > 0,
    "negative values": validation["negative_values"] > 0
}

errors = [name for name, failed in checks.items() if failed]

if errors:
    raise ValueError(
        "Refugee demography validation failed: "
        + "; ".join(errors)
    )

print(
    f"Rows: {validation['rows']:,} | "
    f"Origins: {validation['origins']:,} | "
    f"Destinations: {validation['destinations']:,} | "
    f"Groups: {validation['groups']:,} | "
    f"Coverage: {validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# MERGE AND SUMMARIZE
# ------------------------------------------------------------

if not spark.catalog.tableExists(TARGET_TABLE):

    (
        fact_refugee_demography_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )

else:

    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_refugee_demography_df.alias("s"),
            "t.fact_key = s.fact_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


missing_rows = (
    fact_refugee_demography_df.select("fact_key")
    .join(
        spark.table(TARGET_TABLE).select("fact_key"),
        "fact_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} observations missing after MERGE"
    )


print("FACT REFUGEE DEMOGRAPHY MERGED")

print(f"Target       : {TARGET_TABLE}")
print(f"Source rows  : {validation['rows']:,}")
print(f"Target rows  : {spark.table(TARGET_TABLE).count():,}")
print(f"Origins      : {validation['origins']:,}")
print(f"Destinations : {validation['destinations']:,}")
print(f"Groups       : {validation['groups']:,}")

print(
    f"Coverage     : "
    f"{validation['min_year']}-{validation['max_year']}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# AUDIT GOLD TABLE SCHEMAS
# ------------------------------------------------------------

from pyspark.sql import functions as F

tables = sorted(
    row.tableName
    for row in spark.sql("SHOW TABLES IN dbo").collect()
    if row.tableName.startswith(("dim_", "fact_"))
)

schema_rows = []

for table in tables:
    df = spark.table(f"dbo.{table}")

    for position, field in enumerate(df.schema.fields, 1):
        schema_rows.append((
            table,
            position,
            field.name,
            field.dataType.simpleString(),
            field.nullable
        ))

audit_df = spark.createDataFrame(
    schema_rows,
    [
        "table_name",
        "column_order",
        "column_name",
        "data_type",
        "nullable"
    ]
)

print(f"Gold tables  : {len(tables)}")
print(f"Total columns: {len(schema_rows)}")

display(
    audit_df.orderBy(
        "table_name",
        "column_order"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
