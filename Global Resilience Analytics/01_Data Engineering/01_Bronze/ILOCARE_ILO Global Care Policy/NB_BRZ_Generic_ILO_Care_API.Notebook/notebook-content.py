# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e7cb0791-eca3-4815-9943-148a3b764f08",
# META       "default_lakehouse_name": "LH_Bronze",
# META       "default_lakehouse_workspace_id": "1333b03d-6741-4bb3-a1e8-da2b90f99cab",
# META       "known_lakehouses": [
# META         {
# META           "id": "e7cb0791-eca3-4815-9943-148a3b764f08"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# ------------------------------------------------------------
# PARAMETERS
# ------------------------------------------------------------

p_topic = ""
p_target_folder = "Files/Raw/ilo_care"
p_run_id = ""

p_timeout = 120

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# IMPORTS
# ------------------------------------------------------------

import json
import re
import requests

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# VALIDATE PARAMETERS
# ------------------------------------------------------------

if not all([
    p_topic,
    p_run_id
]):
    raise ValueError(
        "Missing ILO Care parameters"
    )


BASE_URL = (
    "https://webapps.ilo.org/"
    "globalcare"
)


print(f"Topic : {p_topic}")
print(f"Run ID: {p_run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# GET AVAILABLE YEARS
# ------------------------------------------------------------

response = requests.get(
    f"{BASE_URL}/result",
    params={
        "select": "year, count(measurement_id)",
        "filter": (
            f"year ne null "
            f"and topic eq '{p_topic}'"
        ),
        "orderBy": "year asc",
        "lang": "en"
    },
    timeout=int(p_timeout)
)

response.raise_for_status()

year_data = response.json()


if not year_data.get("success"):
    raise ValueError(
        f"ILO Care year request failed: {p_topic}"
    )


year_rows = year_data.get(
    "value",
    []
)


years = sorted({
    int(row["year"])
    for row in year_rows
    if row.get("year") is not None
})


if not years:
    raise ValueError(
        f"No years found for topic: {p_topic}"
    )


print(f"Years: {years}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# GET INDICATORS
# ------------------------------------------------------------

indicator_years = set()


for year in years:

    response = requests.get(
        f"{BASE_URL}/result",
        params={
            "select": (
                "topic, indicator, "
                "indicator_value_id, "
                "indicator_value, "
                "count(measurement_id)"
            ),
            "filter": (
                "indicator_value_id ne null "
                f"and year eq '{year}' "
                f"and topic eq '{p_topic}'"
            ),
            "orderBy": (
                "indicator, indicator_value_id"
            ),
            "lang": "en"
        },
        timeout=int(p_timeout)
    )

    response.raise_for_status()

    data = response.json()


    if not data.get("success"):
        raise ValueError(
            f"Indicator request failed: "
            f"{p_topic} | {year}"
        )


    rows = data.get(
        "value",
        []
    )


    for row in rows:

        indicator = row.get(
            "indicator"
        )

        if indicator:

            indicator_years.add(
                (
                    year,
                    indicator
                )
            )


indicator_years = sorted(
    indicator_years
)


if not indicator_years:
    raise ValueError(
        f"No indicators found for {p_topic}"
    )


print(
    f"Indicator-year combinations: "
    f"{len(indicator_years):,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# GET COUNTRY VALUES
# ------------------------------------------------------------

records = []


for year, indicator in indicator_years:

    response = requests.get(
        f"{BASE_URL}/result",
        params={
            "select": (
                "country, iso3code, "
                "indicator, "
                "indicator_raw_value, "
                "indicator_value, "
                "indicator_value_id"
            ),

            "filter": (
                f"topic eq '{p_topic}' "
                f"and year eq '{year}' "
                f"and indicator eq '{indicator}'"
            ),

            "orderBy": "country asc",
            "lang": "en"
        },
        timeout=int(p_timeout)
    )

    response.raise_for_status()

    data = response.json()


    if not data.get("success"):
        raise ValueError(
            f"Country request failed: "
            f"{p_topic} | {year} | "
            f"{indicator}"
        )


    rows = data.get(
        "value",
        []
    )


    for row in rows:

        row["topic"] = p_topic
        row["year"] = year

        records.append(
            row
        )


if not records:
    raise ValueError(
        f"No country data returned for {p_topic}"
    )


print(
    f"Country measurements: "
    f"{len(records):,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# REMOVE EXACT DUPLICATES
# ------------------------------------------------------------

unique_records = {}

for row in records:

    key = (
        row.get("iso3code"),
        row.get("year"),
        row.get("topic"),
        row.get("indicator"),
        row.get("indicator_value_id"),
        str(row.get("indicator_raw_value"))
    )

    unique_records[key] = row


records = list(
    unique_records.values()
)


print(
    f"Unique measurements: "
    f"{len(records):,}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SAVE RAW JSON
# ------------------------------------------------------------

topic_name = re.sub(
    r"[^A-Za-z0-9]+",
    "_",
    p_topic
).strip("_").lower()


folder = (
    f"{p_target_folder}/"
    f"{topic_name}/"
    f"run_id={p_run_id}"
)

file_path = (
    f"{folder}/"
    f"{topic_name}.json"
)


notebookutils.fs.mkdirs(
    folder
)


notebookutils.fs.put(
    file_path,
    json.dumps(
        records,
        ensure_ascii=False
    ),
    True
)


print(f"Saved: {file_path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# RETURN RESULT
# ------------------------------------------------------------

notebookutils.notebook.exit(
    json.dumps({
        "status": "success",
        "topic": p_topic,
        "years": years,
        "file_path": file_path,
        "rows": len(records)
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
