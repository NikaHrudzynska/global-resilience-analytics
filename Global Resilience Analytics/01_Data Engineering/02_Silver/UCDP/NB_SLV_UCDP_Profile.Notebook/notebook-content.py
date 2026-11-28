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
# CONFIGURATION
# ------------------------------------------------------------


from pyspark.sql import functions as F

TABLES = [
    "bronze_ucdp_ged",
    "bronze_ucdp_country_year",
    "bronze_ucdp_vpp",
    "bronze_ucdp_armed_conflict",
    "bronze_ucdp_actor",
    "bronze_ucdp_onset_intrastate",
    "bronze_ucdp_onset_interstate",
    "bronze_ucdp_termination",
    "bronze_ucdp_external_support"
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE UCDP TABLE SCHEMAS
# ------------------------------------------------------------

for table in TABLES:

    df = spark.table(
        f"LH_Bronze.dbo.{table}"
    )

    print("n" + "=" * 70)
    print(table)
    print("=" * 70)

    print(
        f"Rows: {df.count():,}"
    )

    print(
        f"Columns: {len(df.columns)}"
    )

    print("\nColumns:")

    for col in df.columns:
        print(col)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PREVIEW UCDP TABLES
# ------------------------------------------------------------

for table in TABLES:

    print(f"--- {table} ---")

    display(
        spark.table(
            f"LH_Bronze.dbo.{table}"
        )
        .limit(5)
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PROFILE KEY UCDP VALUES
# ------------------------------------------------------------

# ------------------------------------------------------------
# PROFILE KEY UCDP VALUES
# ------------------------------------------------------------

checks = {

    "bronze_ucdp_ged": [
        "id",
        "year",
        "type_of_violence",
        "conflict_new_id",
        "dyad_new_id",
        "side_a_new_id",
        "side_b_new_id",
        "country",
        "country_id",
        "gwnoa",
        "gwnob",
        "date_start",
        "date_end",
        "best",
        "low",
        "high",
        "deaths_civilians"
    ],

    "bronze_ucdp_country_year": [
        "country",
        "country_id",
        "year",
        "region",
        "sb_exist",
        "sb_total_deaths_best",
        "ns_exist",
        "ns_total_deaths_best",
        "os_exist",
        "os_total_deaths_best"
    ],

    "bronze_ucdp_vpp": [
        "id",
        "year",
        "type_of_violence",
        "country",
        "country_id",
        "date_start",
        "best",
        "low",
        "high"
    ],

    "bronze_ucdp_armed_conflict": [
        "conflict_id",
        "location",
        "year",
        "type_of_conflict",
        "intensity_level",
        "side_a_id",
        "side_b_id",
        "gwno_a",
        "gwno_b",
        "gwno_loc"
    ],

    "bronze_ucdp_actor": [
        "ActorId",
        "NameData",
        "NewName",
        "Org",
        "ConflictId",
        "DyadId",
        "PrimaryParty",
        "GWNOLoc"
    ],

    "bronze_ucdp_onset_intrastate": [
        "abc",
        "name",
        "year",
        "gwno_a",
        "newconf",
        "onset1",
        "onset2",
        "onset3",
        "onset5",
        "onset10",
        "onset20"
    ],

    "bronze_ucdp_onset_interstate": [
        "abc",
        "name",
        "year",
        "gwno_a",
        "newconf",
        "onset1",
        "onset2",
        "onset3",
        "onset5",
        "onset10",
        "onset20"
    ],

    "bronze_ucdp_termination": [
        "conflict_id",
        "year",
        "type_of_conflict",
        "c_epid",
        "c_epno",
        "c_epterm",
        "c_outcome",
        "c_ep_startyear",
        "c_ep_endyear",
        "c_ep_dur"
    ],

    "bronze_ucdp_external_support": [
        "id",
        "year",
        "conflict_id",
        "dyad_id",
        "side_a_id",
        "side_b_id",
        "ext_id",
        "ext_name",
        "ext_nonstate",
        "ext_sup",
        "ext_count",
        "ext_sum"
    ]
}


for table, columns in checks.items():

    print(f"--- {table} ---")

    display(
        spark.table(
            f"LH_Bronze.dbo.{table}"
        )
        .select(*columns)
        .limit(10)
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
