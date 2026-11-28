# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9b4dd79e-95ef-45d9-92b5-ca5fff45dcd6",
# META       "default_lakehouse_name": "LH_Silver",
# META       "default_lakehouse_workspace_id": "1333b03d-6741-4bb3-a1e8-da2b90f99cab",
# META       "known_lakehouses": [
# META         {
# META           "id": "9b4dd79e-95ef-45d9-92b5-ca5fff45dcd6"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ------------------------------------------------------------
# LOAD SILVER SOURCES
# ------------------------------------------------------------

from pyspark.sql import functions as F


wb_df = spark.table("silver_worldbank")
who_df = spark.table("silver_who")


print(
    f"World Bank indicators: "
    f"{wb_df.select('indicator_code').distinct().count()}"
)

print(
    f"WHO indicators       : "
    f"{who_df.select('indicator_code').distinct().count()}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE INDICATOR REFERENCE
# ------------------------------------------------------------

wb_indicators = (
    wb_df
    .select(
        "indicator_code",
        "indicator_name",
        "unit",
        "source",
        "dataset"
    )
    .distinct()
)


who_indicators = (
    who_df
    .select(
        "indicator_code",
        "indicator_name",
        "unit",
        "source",
        "dataset"
    )
    .distinct()
)


ref_indicator_df = (
    wb_indicators
    .unionByName(who_indicators)
    .withColumn(
        "indicator_id",
        F.concat_ws(
            "_",
            F.upper("source"),
            F.col("indicator_code")
        )
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# STANDARDIZE INDICATOR REFERENCE
# ------------------------------------------------------------

ref_indicator_df = (
    ref_indicator_df

    .withColumn(
        "indicator_id",
        F.regexp_replace(
            F.col("indicator_id"),
            r"[^A-Za-z0-9_]",
            "_"
        )
    )

    .withColumn(
        "indicator_group",
        F.when(
            F.col("indicator_code").isin(
                "SP.POP.TOTL",
                "SP.DYN.TFRT.IN",
                "SP.URB.TOTL.IN.ZS"
            ),
            "Demography"
        )

        .when(
            F.col("indicator_code").isin(
                "NY.GDP.PCAP.CD",
                "FP.CPI.TOTL.ZG",
                "SL.UEM.TOTL.ZS"
            ),
            "Economy"
        )

        .when(
            F.col("indicator_code").isin(
                "WHOSIS_000001",
                "WHOSIS_000002",
                "MDG_0000000026",
                "NEONATAL_MORTALITY",
                "UNDER_FIVE_MORTALITY"
            ),
            "Health Outcomes"
        )

        .when(
            F.col("indicator_code").isin(
                "UHC_INDEX_REPORTED",
                "HWF_0001",
                "HWF_0006",
                "MDG_0000000025"
            ),
            "Health System"
        )

        .when(
            F.col("indicator_code").isin(
                "FAMILY_PLANNING_MODERN"
            ),
            "Reproductive Health"
        )

        .when(
            F.col("indicator_code").isin(
                "SDGSUICIDE",
                "ALCOHOL_CONSUMPTION"
            ),
            "Mental & Behavioural Health"
        )

        .when(
            F.col("indicator_code").isin(
                "SDGIPV12M",
                "HOMICIDE_MORTALITY"
            ),
            "Violence & Social Stability"
        )

        .when(
            F.col("indicator_code").isin(
                "MS.MIL.XPND.CD"
            ),
            "Security"
        )

        .when(
            F.col("indicator_code").isin(
                "SH.XPD.CHEX.GD.ZS"
            ),
            "Health Financing"
        )

        .otherwise("Other")
    )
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

rows = ref_indicator_df.count()

codes = (
    ref_indicator_df
    .select(
        "source",
        "indicator_code"
    )
    .distinct()
    .count()
)

duplicates = (
    ref_indicator_df
    .groupBy("indicator_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)


print(f"Indicators : {rows}")
print(f"Unique     : {codes}")
print(f"Duplicates : {duplicates}")


if rows != codes:
    raise ValueError(
        "Indicator reference contains duplicate indicators."
    )

if duplicates != 0:
    raise ValueError(
        "Duplicate indicator_id found."
    )


display(
    ref_indicator_df
    .orderBy(
        "indicator_group",
        "indicator_name"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE AND RECONCILE
# ------------------------------------------------------------

(
    ref_indicator_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ref_indicator")
)


saved_rows = (
    spark.table("ref_indicator")
    .count()
)


print(f"Source rows: {rows}")
print(f"Saved rows : {saved_rows}")


if saved_rows != rows:
    raise ValueError(
        "ref_indicator reconciliation failed."
    )


print("ref_indicator created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
