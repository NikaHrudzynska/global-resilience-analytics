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

from pyspark.sql import functions as F
from delta.tables import DeltaTable


START_YEAR = 1930

END_YEAR = 2035

TARGET_TABLE = "dim_date"


print(
    f"Years: {START_YEAR} - {END_YEAR}"
)

print(
    f"Target table: {TARGET_TABLE}"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE YEAR RANGE
# ------------------------------------------------------------

years = [

    (year,)

    for year in range(
        START_YEAR,
        END_YEAR + 1
    )
]


date_df = spark.createDataFrame(
    years,
    ["year"]
)


print(
    f"Rows created: "
    f"{date_df.count()}"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD DATE DIMENSION
# ------------------------------------------------------------

date_df = (

    date_df

    .withColumn(
        "year_key",
        F.col("year")
    )

    .withColumn(
        "decade",
        (
            F.floor(
                F.col("year") / 10
            ) * 10
        ).cast("int")
    )

    .withColumn(
        "half_century",

        F.when(
            F.col("year") < 2000,
            "1950-1999"
        )

        .otherwise(
            "2000+"
        )
    )

    .withColumn(
        "created_at_utc",
        F.current_timestamp()
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FINAL SCHEMA
# ------------------------------------------------------------

dim_date_df = (

    date_df

    .select(

        "year_key",

        "year",

        "decade",

        "half_century",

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
# VALIDATION 
# ------------------------------------------------------------

print(
    f"Years: "
    f"{dim_date_df.count()}"
)

print(
    f"Minimum year: "
    f"{dim_date_df.agg(F.min('year')).first()[0]}"
)

print(
    f"Maximum year: "
    f"{dim_date_df.agg(F.max('year')).first()[0]}"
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


TARGET_TABLE = "dbo.dim_date"

if not spark.catalog.tableExists(TARGET_TABLE):
    dim_date_df.write.format("delta").saveAsTable(TARGET_TABLE)
else:
    (
        DeltaTable.forName(spark, TARGET_TABLE)
        .alias("t")
        .merge(
            dim_date_df.alias("s"),
            "t.year_key = s.year_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# Verify all source years exist after MERGE
missing_rows = (
    dim_date_df.select("year_key")
    .join(
        spark.table(TARGET_TABLE).select("year_key"),
        "year_key",
        "left_anti"
    )
    .count()
)

if missing_rows:
    raise ValueError(f"{missing_rows} years missing after MERGE")

saved_rows = spark.table(TARGET_TABLE).count()

print("DIM DATE MERGED")
print(f"Target   : {TARGET_TABLE}")
print(f"Years    : {saved_rows:,}")
print(f"Coverage : {START_YEAR}-{END_YEAR}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
