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
# IMPORTS AND CONFIGURATION
# ------------------------------------------------------------

import re
import requests
import pandas as pd

from html.parser import HTMLParser
from datetime import datetime, timezone

from pyspark.sql import functions as F


UN_M49_URL = (
    "https://unstats.un.org/unsd/methodology/m49/overview/"
)

run_time = datetime.now(timezone.utc)

RUN_ID = run_time.strftime("%Y%m%d_%H%M%S")
RETRIEVED_AT = run_time.isoformat()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# DOWNLOAD AND PARSE UN M49 REFERENCE
# ------------------------------------------------------------

response = requests.get(
    UN_M49_URL,
    timeout=60
)

response.raise_for_status()


class TableParser(HTMLParser):

    def __init__(self):
        super().__init__()
        self.rows = []
        self.row = []
        self.cell = []
        self.in_cell = False

    def handle_starttag(self, tag, attrs):

        if tag in ("td", "th"):
            self.in_cell = True
            self.cell = []

    def handle_data(self, data):

        if self.in_cell:
            self.cell.append(data)

    def handle_endtag(self, tag):

        if tag in ("td", "th"):

            value = " ".join(
                "".join(self.cell).split()
            )

            self.row.append(value)
            self.in_cell = False

        elif tag == "tr":

            if self.row:
                self.rows.append(self.row)

            self.row = []


parser = TableParser()
parser.feed(response.text)


records = []

for row in parser.rows:

    for i in range(len(row) - 2):

        m49 = row[i]
        iso2 = row[i + 1]
        iso3 = row[i + 2]

        if (
            re.fullmatch(r"\d{3}", m49)
            and re.fullmatch(r"[A-Z]{2}", iso2)
            and re.fullmatch(r"[A-Z]{3}", iso3)
            and i > 0
        ):

            records.append({
                "country_name_un": row[i - 1],
                "m49_code": m49,
                "iso2": iso2,
                "iso3": iso3
            })


country_pd = (
    pd.DataFrame(records)
    .drop_duplicates(
        subset=["m49_code"]
    )
    .reset_index(drop=True)
)


if country_pd.empty:

    raise ValueError(
        "No UN M49 mappings were extracted."
    )


print(
    f"UN M49 mappings extracted: "
    f"{len(country_pd):,}"
)

display(country_pd.head(20))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# ADD REFERENCE METADATA
# ------------------------------------------------------------

country_pd = country_pd.assign(
    source="UNSD",
    dataset=(
        "Standard Country or Area Codes "
        "for Statistical Use (M49)"
    ),
    retrieved_at=RETRIEVED_AT,
    run_id=RUN_ID
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE COUNTRY REFERENCE
# ------------------------------------------------------------

if country_pd["m49_code"].duplicated().any():
    raise ValueError("Duplicate M49 codes found.")

if country_pd["iso3"].duplicated().any():
    raise ValueError("Duplicate ISO3 codes found.")


invalid_m49 = (
    ~country_pd["m49_code"]
    .str.fullmatch(r"\d{3}")
)

invalid_iso3 = (
    ~country_pd["iso3"]
    .str.fullmatch(r"[A-Z]{3}")
)


if invalid_m49.any():
    raise ValueError("Invalid M49 codes found.")

if invalid_iso3.any():
    raise ValueError("Invalid ISO3 codes found.")


print(
    f"Valid M49 → ISO3 mappings: "
    f"{len(country_pd):,}"
)

print(
    "Country reference validation successful"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SANITY CHECK
# ------------------------------------------------------------

display(
    country_pd[
        country_pd["m49_code"].isin(
            [
                "250",
                "276",
                "616",
                "804",
                "840"
            ]
        )
    ][
        [
            "m49_code",
            "iso2",
            "iso3",
            "country_name_un"
        ]
    ]
    .sort_values("m49_code")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PANDAS TO SPARK
# ------------------------------------------------------------

country_ref_df = spark.createDataFrame(
    country_pd
)

print(
    f"Reference rows: "
    f"{country_ref_df.count():,}"
)

country_ref_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE COUNTRY REFERENCE
# ------------------------------------------------------------

(
    country_ref_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ref_country")
)

print("Delta table created: ref_country")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RECONCILIATION
# ------------------------------------------------------------

saved_ref_df = spark.table("ref_country")

source_rows = country_ref_df.count()
saved_rows = saved_ref_df.count()

print(f"Source rows: {source_rows:,}")
print(f"Saved rows : {saved_rows:,}")

if source_rows != saved_rows:
    raise ValueError(
        "Country reference reconciliation failed."
    )

print(
    "Country reference reconciliation successful"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
