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

# PARAMETERS
# UCDP provid with ZIP, CSV, and XLSX datasets

p_source = ""
p_dataset = ""
p_version = ""

p_url = ""
p_file_name = ""
p_file_type = "csv"

p_target_folder = "Files/Raw"
p_run_id = ""

p_timeout = 180

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# IMPORTS

import io
import os
import json
import zipfile
import requests
import pandas as pd

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# DECODE CSV

def decode_csv(content):

    for encoding in [
        "utf-8-sig",
        "utf-8",
        "cp1252",
        "latin1"
    ]:
        try:
            return content.decode(encoding)

        except UnicodeDecodeError:
            continue

    raise ValueError(
        "Unable to decode CSV"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# DOWNLOAD

if not all([
    p_dataset,
    p_url,
    p_file_name,
    p_run_id
]):
    raise ValueError("Missing ingestion parameters")


response = requests.get(
    p_url,
    timeout=int(p_timeout)
)

response.raise_for_status()


folder = (
    f"{p_target_folder}/"
    f"{p_source.lower()}/"
    f"run_id={p_run_id}"
)

notebookutils.fs.mkdirs(folder)


if p_file_type == "csv":

    csv_name = p_file_name

    csv_text = decode_csv(response.content)


elif p_file_type == "zip_csv":

    with zipfile.ZipFile(
        io.BytesIO(response.content)
    ) as archive:

        names = [
            name for name in archive.namelist()
            if name.lower().endswith(".csv")
        ]

        if len(names) != 1:
            raise ValueError(
                f"Expected 1 CSV in ZIP, found {len(names)}"
            )

        csv_name = os.path.basename(names[0])

        csv_text = decode_csv(archive.read(names[0])
        )


elif p_file_type == "xlsx":

    frame = pd.read_excel(
        io.BytesIO(response.content),
        dtype=str
    )

    csv_name = (
        os.path.splitext(p_file_name)[0]
        + ".csv"
    )

    csv_text = frame.to_csv(
        index=False
    )


else:
    raise ValueError(
        f"Unsupported file type: {p_file_type}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# VALIDATE AND SAVE

validation_df = pd.read_csv(
    io.StringIO(csv_text),
    dtype=str,
    low_memory=False
)


if validation_df.empty:
    raise ValueError(
        f"{p_dataset}: CSV contains no rows"
    )


file_path = f"{folder}/{csv_name}"


notebookutils.fs.put(
    file_path,
    csv_text,
    True
)


print(
    f"{p_dataset}: "
    f"{len(validation_df):,} rows"
)

print(f"Saved: {file_path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# RETURN RESULT

notebookutils.notebook.exit(
    json.dumps({
        "status": "success",
        "dataset": p_dataset,
        "version": p_version,
        "file_path": file_path,
        "rows": len(validation_df)
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
