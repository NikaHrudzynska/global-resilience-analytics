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
# LOAD UCDP COUNTRY REFERENCES
# ------------------------------------------------------------

from pyspark.sql import functions as F


intra = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_onset_intrastate"
)

inter = spark.table(
    "LH_Bronze.dbo.bronze_ucdp_onset_interstate"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CREATE UCDP COUNTRY REFERENCE
# ------------------------------------------------------------

ref_ucdp_country_df = (
    intra
    .select(
        F.col("gwno_a").alias("gwno"),
        F.col("abc").alias("iso3"),
        F.col("name").alias("country_name")
    )
    .unionByName(
        inter.select(
            F.col("gwno_a").alias("gwno"),
            F.col("abc").alias("iso3"),
            F.col("name").alias("country_name")
        )
    )
    .filter(
        F.col("gwno").isNotNull()
        & F.col("iso3").isNotNull()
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
# ADD CANONICAL ENTITY CODE
# ------------------------------------------------------------

global_country_df = (
    spark.table("ref_country")
    .select(
        F.upper(F.trim("iso3"))
            .alias("canonical_iso3"),

        F.lower(
            F.regexp_replace(
                F.trim("country_name_un"),
                r"[^A-Za-z0-9]+",
                ""
            )
        ).alias("country_name_key")
    )
    .dropDuplicates(["country_name_key"])
)


# ------------------------------------------------------------
# CONTROLLED UCDP ENTITY MAPPINGS
# ------------------------------------------------------------

MODERN_CODES = {
    # Previous mappings
    "AAB": "ATG",   # Antigua and Barbuda
    "VEN": "VEN",   # Venezuela
    "BOL": "BOL",   # Bolivia
    "UKG": "GBR",   # United Kingdom
    "NTH": "NLD",   # Netherlands
    "CZR": "CZE",   # Czech Republic
    "PAP": "VAT",   # Vatican City
    "KOS": "XKX",   # Kosovo
    "MLD": "MDA",   # Moldova
    "CAP": "CPV",   # Cabo Verde
    "STP": "STP",   # Sao Tome and Principe
    "TAZ": "TZA",   # Tanzania

    # Remaining modern entities
    "BOS": "BIH",   # Bosnia and Herzegovina
    "CDI": "CIV",   # Ivory Coast
    "DRC": "COD",   # DR Congo
    "ZIM": "ZWE",   # Zimbabwe
    "SWA": "SWZ",   # Eswatini
    "MAG": "MDG",   # Madagascar
    "IRN": "IRN",   # Iran
    "TUR": "TUR",   # Türkiye
    "SYR": "SYR",   # Syria
    "TAW": "TWN",   # Taiwan
    "PRK": "PRK",   # North Korea
    "ROK": "KOR",   # South Korea
    "MYA": "MMR",   # Myanmar
    "SRI": "LKA",   # Sri Lanka
    "CAM": "KHM",   # Cambodia
    "LAO": "LAO",   # Laos
    "BRU": "BRN",   # Brunei
    "ETM": "TLS",   # Timor-Leste
    "NAU": "NRU",   # Nauru
    "FSM": "FSM",   # Micronesia
    "WSM": "WSM",   # Samoa
}


HISTORICAL_CODES = {
    # Previous historical entities
    "GDR": "HIST_GDR",   # German Democratic Republic
    "CZE": "HIST_CSK",   # Czechoslovakia
    "SER": "HIST_YUG",   # Yugoslavia / Serbia context
    "RUS": "HIST_SUN",   # Soviet Union / Russia context
    "ZAN": "HIST_ZAN",   # Zanzibar

    # Remaining historical entities
    "YEM": "HIST_YAR",   # Yemen Arab Republic
    "YPR": "HIST_YPR",   # People's Republic of Yemen
    "TBT": "HIST_TBT",   # Tibet
    "HYD": "HIST_HYD",   # Hyderabad
    "DRV": "HIST_DRV",   # North Vietnam
    "RVN": "HIST_RVN",   # South Vietnam
}


def mapping_expression(mapping):

    return F.create_map(
        *[
            item
            for source_code, target_code in mapping.items()
            for item in (
                F.lit(source_code),
                F.lit(target_code)
            )
        ]
    )


modern_map = mapping_expression(MODERN_CODES)
historical_map = mapping_expression(HISTORICAL_CODES)


ucdp_prepared_df = (
    ref_ucdp_country_df
    .select(
        F.col("gwno").cast("int").alias("gwno"),
        F.upper(F.trim("iso3")).alias("gw_code"),
        F.trim("country_name").alias("country_name")
    )
    .withColumn(
        "country_name_key",
        F.lower(
            F.regexp_replace(
                F.trim("country_name"),
                r"[^A-Za-z0-9]+",
                ""
            )
        )
    )
)


ref_ucdp_country_mapped_df = (
    ucdp_prepared_df

    .join(
        F.broadcast(global_country_df),
        "country_name_key",
        "left"
    )

    .withColumn(
        "canonical_iso3",
        F.coalesce(
            F.element_at(
                modern_map,
                F.col("gw_code")
            ),
            F.col("canonical_iso3")
        )
    )

    .withColumn(
        "historical_entity_code",
        F.element_at(
            historical_map,
            F.col("gw_code")
        )
    )

    .withColumn(
        "canonical_entity_code",
        F.coalesce(
            F.col("canonical_iso3"),
            F.col("historical_entity_code")
        )
    )

    .withColumn(
        "mapping_status",
        F.when(
            F.col("canonical_iso3").isNotNull(),
            F.lit("MAPPED_MODERN")
        )
        .when(
            F.col("historical_entity_code").isNotNull(),
            F.lit("MAPPED_HISTORICAL")
        )
        .otherwise(
            F.lit("UNMAPPED")
        )
    )

    .select(
        "gwno",
        "gw_code",
        "country_name",
        "canonical_iso3",
        "historical_entity_code",
        "canonical_entity_code",
        "mapping_status"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE MAPPING
# ------------------------------------------------------------

mapping_summary_df = (
    ref_ucdp_country_mapped_df
    .groupBy("mapping_status")
    .agg(
        F.count("*").alias("entities")
    )
    .orderBy("mapping_status")
)


unmapped_df = (
    ref_ucdp_country_mapped_df
    .filter(
        F.col("mapping_status") == "UNMAPPED"
    )
    .select(
        "gwno",
        "gw_code",
        "country_name"
    )
    .orderBy("gwno")
)


display(mapping_summary_df)


unmapped_count = unmapped_df.count()

print(
    f"Total mappings  : "
    f"{ref_ucdp_country_mapped_df.count():,}"
)

print(
    f"Unmapped entities: "
    f"{unmapped_count:,}"
)


unmapped_df.show(
    100,
    truncate=False
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE REFERENCE
# ------------------------------------------------------------

if unmapped_count:

    raise ValueError(
        f"Cannot save ref_ucdp_country: "
        f"{unmapped_count} entities remain unmapped"
    )


ref_ucdp_snapshot_df = spark.createDataFrame(
    ref_ucdp_country_mapped_df.collect(),
    schema=ref_ucdp_country_mapped_df.schema
)


(
    ref_ucdp_snapshot_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ref_ucdp_country")
)


saved_rows = (
    spark.table("ref_ucdp_country")
    .count()
)


if saved_rows != ref_ucdp_snapshot_df.count():

    raise ValueError(
        "ref_ucdp_country row mismatch after save"
    )


print(
    "REF UCDP COUNTRY UPDATED"
)

print(
    f"Rows  : {saved_rows:,}"
)

print(
    "Fields: gwno, gw_code, country_name, "
    "canonical_iso3, historical_entity_code, "
    "canonical_entity_code, mapping_status"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
