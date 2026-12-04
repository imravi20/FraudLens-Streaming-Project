# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Generate fraud watchlist JSON files from CSV

import pandas as pd
import json
import time
from datetime import datetime
import os


# ============================================================
# 1. READ WATCHLIST CSV FILE
# ============================================================

csv_path = "/Workspace/Users/rabimajumder08@gmail.com/Project_FraudLens/fraud_watchlist_file_generator/fraud_watchlist.csv"

df = pd.read_csv(csv_path)

# Keep entity_id as a string
df["entity_id"] = df["entity_id"].astype(str)


# ============================================================
# 2. DEFINE OUTPUT VOLUME PATH
# ============================================================

output_path = "/Volumes/fraudlens/source/fraud_watchlist/source_data/"

# Create the output directory if it does not exist
dbutils.fs.mkdirs(output_path)


# ============================================================
# 3. FIND THE LATEST PROCESSED WATCHLIST ID
# ============================================================

latest_watchlist_id = None
max_id_num = 0

try:

    existing_files = dbutils.fs.ls(output_path)

    if existing_files:

        print(f"Found {len(existing_files)} existing files.")
        print("Checking previously generated watchlist records...\n")

        # Read existing JSON files and find the highest watchlist ID

        for file_info in existing_files:

            if file_info.name.endswith(".json"):

                try:

                    content = dbutils.fs.head(file_info.path, 10000)

                    record = json.loads(content)

                    watchlist_id = record.get("watchlist_id", "")

                    # Extract numeric part from IDs such as WL000001

                    if watchlist_id.startswith("WL"):

                        id_num = int(watchlist_id[2:])

                        if id_num > max_id_num:

                            max_id_num = id_num
                            latest_watchlist_id = watchlist_id

                except Exception:
                    continue

        # Resume from the next unprocessed watchlist record

        if latest_watchlist_id:

            print(f"Latest processed ID: {latest_watchlist_id}")
            print(f"Numeric ID: {max_id_num}")

            df["_id_num"] = df["watchlist_id"].str[2:].astype(int)

            df = (
                df[df["_id_num"] > max_id_num]
                .drop(columns=["_id_num"])
                .reset_index(drop=True)
            )

            print(f"Remaining records to process: {len(df)}\n")

        else:

            print("No valid watchlist IDs found.")
            print("Starting from the beginning.\n")

    else:

        print("No existing JSON files found.")
        print("Starting from the beginning.\n")

except Exception as e:

    print(f"Could not check existing files: {e}")
    print("Starting from the beginning.\n")


# ============================================================
# 4. GENERATE JSON FILES FOR NEW WATCHLIST RECORDS
# ============================================================

if len(df) == 0:

    print("All watchlist records have already been processed!")

else:

    print(f"Records to process: {len(df)}")
    print(f"Output location: {output_path}")

    print("\n" + "=" * 60 + "\n")

    # Process one watchlist record at a time

    for index, row in df.iterrows():

        # Convert the current CSV row into a dictionary

        watchlist_record = row.to_dict()

        # Ensure entity_id remains a string

        watchlist_record["entity_id"] = str(
            watchlist_record["entity_id"]
        )

        print(f"Record being written: {watchlist_record}")

        # Generate a unique filename using the current timestamp

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")

        filename = f"fraud_watchlist_{timestamp}_{index}.json"

        file_path = f"{output_path}/{filename}"

        # Convert the dictionary into JSON text

        json_content = json.dumps(watchlist_record)

        # Write the JSON record to the Unity Catalog Volume

        dbutils.fs.put(
            file_path,
            json_content,
            overwrite=True
        )

        print(f"Record {index + 1}/{len(df)} written: {filename}")

        print(
            f"Watchlist ID: {watchlist_record.get('watchlist_id')}"
        )

        # Wait 5 seconds before generating the next file

        if index < len(df) - 1:

            print("Waiting 5 seconds...\n")

            time.sleep(5)


# ============================================================
# 5. GENERATION SUMMARY
# ============================================================

    print("\n" + "=" * 60)

    print(
        f"\nCompleted! Generated {len(df)} JSON files "
        f"in {output_path}"
    )
