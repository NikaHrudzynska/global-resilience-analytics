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

from functools import reduce
from pyspark.sql import functions as F
from delta.tables import DeltaTable


SOURCE_TABLE = "dbo_1.silver_ucdp_event"
ENTITY_DIM = "dbo.dim_entity"
DATE_DIM = "dbo.dim_date"
TARGET_TABLE = "dbo.fact_conflict_event"


event_df = spark.table(SOURCE_TABLE)


entity_dim_df = (
    spark.table(ENTITY_DIM)
    .select(
        "entity_key",
        F.upper(F.trim("entity_code"))
            .alias("iso3")
    )
    .filter(F.col("iso3").isNotNull())
    .distinct()
)


date_dim_df = (
    spark.table(DATE_DIM)
    .select(
        "year_key",
        F.col("year").cast("int").alias("year")
    )
    .distinct()
)


REQUIRED_COLUMNS = {
    "event_id",
    "year",
    "iso3",
    "conflict_id",
    "dyad_id",
    "actor_a_id",
    "actor_b_id",
    "date_start",
    "date_end",
    "deaths_best",
    "deaths_low",
    "deaths_high",
    "civilian_deaths"
}


missing_columns = (
    REQUIRED_COLUMNS
    - set(event_df.columns)
)


if missing_columns:
    raise ValueError(
        "Missing UCDP event columns: "
        f"{sorted(missing_columns)}"
    )


print(f"Source table : {SOURCE_TABLE}")
print(f"Entity dim   : {ENTITY_DIM}")
print(f"Date dim     : {DATE_DIM}")
print(f"Target table : {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD CONFLICT EVENT FACT
# ------------------------------------------------------------

def source_column(
    name,
    data_type="string"
):

    if name in event_df.columns:
        return F.col(name).cast(data_type)

    return F.lit(None).cast(data_type)


source_df = (
    event_df

    .filter(
        F.col("event_id").isNotNull()
        & F.col("iso3").isNotNull()
        & F.col("year").isNotNull()
    )

    .select(
        F.col("event_id").cast("long")
            .alias("event_id"),

        source_column("event_relid")
            .alias("event_relid"),

        F.upper(F.trim("iso3"))
            .alias("iso3"),

        F.col("year").cast("int")
            .alias("year"),

        source_column(
            "type_of_violence",
            "int"
        ).alias("type_of_violence"),

        source_column("violence_type")
            .alias("violence_type"),

        F.col("conflict_id").cast("long")
            .alias("conflict_id"),

        source_column("conflict_name")
            .alias("conflict_name"),

        F.col("dyad_id").cast("long")
            .alias("dyad_id"),

        source_column("dyad_name")
            .alias("dyad_name"),

        F.col("actor_a_id").cast("long")
            .alias("actor_a_id"),

        source_column("actor_a")
            .alias("actor_a"),

        F.col("actor_b_id").cast("long")
            .alias("actor_b_id"),

        source_column("actor_b")
            .alias("actor_b"),

        source_column("country")
            .alias("country"),

        source_column("gwno", "int")
            .alias("gwno"),

        source_column("region")
            .alias("region"),

        F.to_date("date_start")
            .alias("date_start"),

        F.to_date("date_end")
            .alias("date_end"),

        source_column("adm_1")
            .alias("adm_1"),

        source_column("adm_2")
            .alias("adm_2"),

        source_column("latitude", "double")
            .alias("latitude"),

        source_column("longitude", "double")
            .alias("longitude"),

        source_column("geo_precision", "int")
            .alias("geo_precision"),

        F.col("deaths_best").cast("int")
            .alias("deaths_best"),

        F.col("deaths_low").cast("int")
            .alias("deaths_low"),

        F.col("deaths_high").cast("int")
            .alias("deaths_high"),

        source_column("deaths_a", "int")
            .alias("deaths_a"),

        source_column("deaths_b", "int")
            .alias("deaths_b"),

        F.col("civilian_deaths").cast("int")
            .alias("civilian_deaths"),

        source_column("unknown_deaths", "int")
            .alias("unknown_deaths"),

        source_column(
            "non_ordered_fatality_bounds",
            "boolean"
        ).alias(
            "non_ordered_fatality_bounds"
        ),

        source_column("event_clarity", "int")
            .alias("event_clarity"),

        source_column("source")
            .alias("source_system"),

        source_column("dataset")
            .alias("source_dataset"),

        source_column("run_id")
            .alias("source_run_id")
    )
)


fact_conflict_event_df = (
    source_df

    .join(
        F.broadcast(entity_dim_df),
        "iso3",
        "inner"
    )

    .join(
        F.broadcast(date_dim_df),
        "year",
        "inner"
    )

    .withColumn(
        "event_key",
        F.concat(
            F.lit("UCDP_EVT_"),
            F.col("event_id")
        )
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
    )

    .select(
        "event_key",
        "event_id",
        "event_relid",

        "entity_key",
        "year_key",

        "type_of_violence",
        "violence_type",

        "conflict_id",
        "conflict_name",
        "dyad_id",
        "dyad_name",

        "actor_a_id",
        "actor_a",
        "actor_b_id",
        "actor_b",

        "country",
        "gwno",
        "region",

        "date_start",
        "date_end",

        "adm_1",
        "adm_2",
        "latitude",
        "longitude",
        "geo_precision",

        "deaths_best",
        "deaths_low",
        "deaths_high",
        "deaths_a",
        "deaths_b",
        "civilian_deaths",
        "unknown_deaths",

        "non_ordered_fatality_bounds",
        "event_clarity",

        "source_system",
        "source_dataset",
        "source_run_id",
        "created_at_utc"
    )
)


source_rows = source_df.count()
fact_rows = fact_conflict_event_df.count()


print(f"Eligible source rows: {source_rows:,}")
print(f"Fact rows          : {fact_rows:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DIAGNOSE DIMENSION JOIN LOSS
# ------------------------------------------------------------

diagnostics = {
    "entity": (
        source_df
        .join(
            F.broadcast(
                entity_dim_df.select("iso3")
            ),
            "iso3",
            "left_semi"
        )
        .count()
    ),

    "date": (
        source_df
        .join(
            F.broadcast(
                date_dim_df.select("year")
            ),
            "year",
            "left_semi"
        )
        .count()
    )
}


print(f"Source rows: {source_rows:,}")


for dimension, matched_rows in diagnostics.items():

    print(
        f"{dimension:<10}: "
        f"{matched_rows:,} matched | "
        f"{source_rows - matched_rows:,} lost"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE
# ------------------------------------------------------------

death_columns = [
    "deaths_best",
    "deaths_low",
    "deaths_high",
    "deaths_a",
    "deaths_b",
    "civilian_deaths",
    "unknown_deaths"
]


negative_death = reduce(
    lambda left, right: left | right,
    [
        F.coalesce(
            F.col(column) < 0,
            F.lit(False)
        )
        for column in death_columns
    ]
)


validation = (
    fact_conflict_event_df

    .agg(
        F.count("*").alias("rows"),

        F.countDistinct("event_key")
            .alias("unique_events"),

        F.countDistinct("entity_key")
            .alias("entities"),

        F.countDistinct("year_key")
            .alias("years"),

        F.min("year_key").alias("min_year"),
        F.max("year_key").alias("max_year"),

        F.sum(
            F.when(
                negative_death,
                1
            ).otherwise(0)
        ).alias("negative_deaths"),

        F.sum(
            F.when(
                F.col(
                    "non_ordered_fatality_bounds"
                ),
                1
            ).otherwise(0)
        ).alias("bounds_flags"),

        F.sum(
            F.when(
                F.col("date_start").isNotNull()
                & F.col("date_end").isNotNull()
                & (
                    F.col("date_start")
                    > F.col("date_end")
                ),
                1
            ).otherwise(0)
        ).alias("invalid_dates")
    )

    .first()
)


checks = {
    "empty fact":
        validation["rows"] == 0,

    "dimension join row loss":
        validation["rows"] != source_rows,

    "duplicate events":
        validation["rows"]
        != validation["unique_events"],

    "negative deaths":
        validation["negative_deaths"] > 0,

    "start date after end date":
        validation["invalid_dates"] > 0
}


errors = [
    name
    for name, failed in checks.items()
    if failed
]


if errors:
    raise ValueError(
        "Conflict-event validation failed: "
        + "; ".join(errors)
    )


print(
    f"Rows: {validation['rows']:,} | "
    f"Entities: {validation['entities']:,} | "
    f"Years: {validation['years']} | "
    f"Coverage: {validation['min_year']}-"
    f"{validation['max_year']}"
)

print(
    f"Non-ordered fatality bounds: "
    f"{validation['bounds_flags']:,}"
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


TARGET_TABLE = "dbo.fact_conflict_event"
MERGE_KEYS = ["event_key"]

if not spark.catalog.tableExists(TARGET_TABLE):
    (
        fact_conflict_event_df.write
        .format("delta")
        .saveAsTable(TARGET_TABLE)
    )
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            fact_conflict_event_df.alias("s"),
            "t.event_key = s.event_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source events exist after MERGE
missing_rows = (
    fact_conflict_event_df.select(*MERGE_KEYS)
    .join(
        spark.table(TARGET_TABLE).select(*MERGE_KEYS),
        MERGE_KEYS,
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(
        f"{missing_rows} conflict events missing after MERGE"
    )

saved_rows = spark.table(TARGET_TABLE).count()

print("FACT CONFLICT EVENT MERGED")
print(f"Target       : {TARGET_TABLE}")
print(f"Rows         : {saved_rows:,}")
print(f"Entities     : {validation['entities']:,}")
print(f"Years        : {validation['years']:,}")
print(
    f"Coverage     : "
    f"{validation['min_year']}-{validation['max_year']}"
)
print(f"Bounds flags : {validation['bounds_flags']:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
