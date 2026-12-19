# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Generate and Load Synthetic Raw Agriculture Data
# MAGIC
# MAGIC This notebook generates synthetic source-system records and writes them as CSV
# MAGIC files into the configured raw Volume folders.
# MAGIC
# MAGIC It is intentionally limited to raw data generation and loading. Bronze and Silver
# MAGIC transformations will be implemented in later notebooks.

# COMMAND ----------

from datetime import datetime, timedelta

from pyspark.sql import functions as F

CONFIG_TABLE = "barla_kumar.dev_utils.ingestion_config"
RAW_VOLUME_BASE = "/Volumes/barla_kumar/raw_data/raw_files"
RECORD_COUNT_PER_SOURCE = 100

print(f"Configuration table: {CONFIG_TABLE}")
print(f"Raw Volume base path: {RAW_VOLUME_BASE}")
print(f"Records per source: {RECORD_COUNT_PER_SOURCE}")

# COMMAND ----------

# Read active source definitions from the managed metadata table.
config_df = (
    spark.table(CONFIG_TABLE)
         .filter(F.lower(F.col("active_flag").cast("string")) == "true")
)

display(config_df)

# COMMAND ----------

def generate_records(source_name, record_count=100, faulty=False):
    """Create deterministic synthetic agriculture records as raw strings."""
    crops = ["Rice", "Wheat", "Cotton", "Maize", "Sugarcane"]
    grades = ["A", "B"]
    destinations = [
        "Hyderabad",
        "Bengaluru",
        "Chennai",
        "Pune",
        "Delhi",
        "Mumbai",
        "Kolkata"
    ]

    records = []
    is_erp = source_name == "erp_harvest"
    id_prefix = "ERP" if is_erp else "PART"
    id_start = 1001 if is_erp else 2001
    timestamp_offset = 0 if is_erp else 30

    for index in range(record_count):
        record_number = id_start + index
        harvest_day = 15 + (index % 5)
        quantity = 650 + ((index * 137 + timestamp_offset * 23) % 1600)
        event_minutes = timestamp_offset + index * 5
        event_hour = 8 + event_minutes // 60
        event_minute = event_minutes % 60

        records.append({
            "record_id": f"{id_prefix}-{record_number}",
            "farm_id": f"FARM-{(index % 50) + 1:02d}",
            "crop_type": crops[index % len(crops)],
            "harvest_date": f"2026-12-{harvest_day:02d}",
            "quantity_kg": str(quantity),
            "quality_grade": grades[index % len(grades)],
            "destination": destinations[index % len(destinations)],
            "source_updated_at": (
                f"2026-12-19T{event_hour:02d}:{event_minute:02d}:00Z"
            )
        })

    if faulty and not is_erp:
        # Controlled defects for the later failure demonstration.
        records[6]["quantity_kg"] = "unknown"
        records[7]["quantity_kg"] = "-450"
        records[8]["record_id"] = records[6]["record_id"]
        records[99]["source_updated_at"] = "2026-12-15T06:00:00Z"

    return spark.createDataFrame(records)

# COMMAND ----------

generated_sources = []

for source in config_df.collect():
    source_name = source["source_name"]
    target_path = source["landing_path"]

    source_df = generate_records(
        source_name=source_name,
        record_count=RECORD_COUNT_PER_SOURCE,
        faulty=False
    )

    # Raw data is written as CSV with the header preserved.
    (
        source_df.coalesce(1)
                 .write
                 .mode("overwrite")
                 .option("header", "true")
                 .csv(target_path)
    )

    generated_sources.append((source_name, target_path))
    print(f"Wrote {RECORD_COUNT_PER_SOURCE} records to {target_path}")

# COMMAND ----------

# Generate the deliberately faulty partner file outside the active source folders.
faulty_path = f"{RAW_VOLUME_BASE}/test_faults/partner_shipments_faulty"
faulty_df = generate_records(
    source_name="partner_shipments",
    record_count=RECORD_COUNT_PER_SOURCE,
    faulty=True
)

(
    faulty_df.coalesce(1)
             .write
             .mode("overwrite")
             .option("header", "true")
             .csv(faulty_path)
)

print(f"Wrote faulty test data to {faulty_path}")

# COMMAND ----------

# Verify generated files and record counts.
for source_name, target_path in generated_sources:
    print(f"\\n{source_name}: {target_path}")
    display(dbutils.fs.ls(target_path))

    check_df = (
        spark.read
             .option("header", "true")
             .csv(target_path)
    )
    print(f"Record count: {check_df.count()}")
    display(check_df.limit(5))

print(f"\\nFaulty test data: {faulty_path}")
display(dbutils.fs.ls(faulty_path))

faulty_check_df = (
    spark.read
         .option("header", "true")
         .csv(faulty_path)
)

print(f"Faulty record count: {faulty_check_df.count()}")
display(faulty_check_df.limit(5))

# COMMAND ----------

# The next notebook will read these raw files and create Bronze/Silver outputs.
