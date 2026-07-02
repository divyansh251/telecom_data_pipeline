# Databricks notebook source
spark.sql("USE CATALOG telecom_dev")
spark.sql("USE SCHEMA silver")

# COMMAND ----------

from pyspark.sql.functions import (
    col, sha2, concat_ws, row_number, coalesce,
    when, to_utc_timestamp, current_timestamp,
    from_json, regexp_extract, to_timestamp, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType
)
from pyspark.sql import Window

# COMMAND ----------

# Read raw JSON strings from Bronze
netflow_schema = StructType([
    StructField("device_id", StringType()),
    StructField("event_timestamp", StringType()),
    StructField("bytes_in", LongType()),
    StructField("bytes_out", LongType()),
    StructField("protocol", StringType()),
])

df_netflow_parsed = (
    spark.table("telecom_dev.bronze.netflow_records")
    .withColumn("parsed", from_json(col("raw_line"), netflow_schema))
)

df_netflow_parsed.show(5)

# COMMAND ----------

# Read raw JSON strings from Bronze
netflow_schema = StructType([
    StructField("device_id", StringType()),
    StructField("event_timestamp", StringType()),
    StructField("bytes_in", LongType()),
    StructField("bytes_out", LongType()),
    StructField("protocol", StringType()),
])

df_netflow_parsed = (
    spark.table("telecom_dev.bronze.netflow_records")
    .withColumn("parsed", from_json(col("raw_line"), netflow_schema))
    .select(
        col("parsed.device_id"),
        col("parsed.event_timestamp"),
        col("parsed.bytes_in"),
        col("parsed.bytes_out"),
        col("parsed.protocol"),
        col("_ingested_at"),
    )
)

# Dedup using SHA-256 hash + row_number window
# Same approach as the blog but with your own field names
dedup_window = (
    Window
    .partitionBy("device_id", "event_timestamp", "protocol")
    .orderBy(col("_ingested_at").desc())
)

df_netflow_deduped = (
    df_netflow_parsed
    .withColumn(
        "_row_hash",
        sha2(concat_ws("|",
            col("device_id"),
            col("event_timestamp"),
            col("protocol")
        ), 256)
    )
    .withColumn("_rn", row_number().over(dedup_window))
    .filter(col("_rn") == 1)
    .drop("_rn", "_row_hash")
)

before = df_netflow_parsed.count()
after  = df_netflow_deduped.count()
dupes  = before - after
pct    = (dupes / before) * 100

print(f"Before dedup : {before:,}")
print(f"After dedup  : {after:,}")
print(f"Dupes removed: {dupes:,}  ({pct:.1f}%)")

# COMMAND ----------

# Parse all 3 vendor schemas from Bronze
# Each vendor named the same fields differently:
# Cisco  → cpu_util_pct,  temp_celsius
# Juniper→ cpu_usage,     temp_fahrenheit
# Nokia  → proc_load,     temp_celsius (but deviceId not device_id!)

vendor_schema = StructType([
    StructField("device_id",        StringType()),
    StructField("deviceId",         StringType()),   # Nokia uses camelCase
    StructField("event_timestamp",  StringType()),
    StructField("eventTimestamp",   StringType()),   # Nokia camelCase
    StructField("cpu_util_pct",     DoubleType()),   # Cisco
    StructField("cpu_usage",        DoubleType()),   # Juniper
    StructField("proc_load",        DoubleType()),   # Nokia
    StructField("temp_celsius",     DoubleType()),   # Cisco + Nokia
    StructField("temp_fahrenheit",  DoubleType()),   # Juniper only
])

df_vendor_parsed = (
    spark.table("telecom_dev.bronze.vendor_telemetry")
    .withColumn("p", from_json(col("raw_line"), vendor_schema))
    .select("p.*", "_ingested_at")
)

# Canonical schema — coalesce tries each vendor's field name in order
# First non-null wins. This is config-driven and scales to N vendors.
df_vendor_unified = df_vendor_parsed.select(
    coalesce(col("device_id"), col("deviceId"))
        .alias("device_id"),
    coalesce(col("event_timestamp"), col("eventTimestamp"))
        .alias("event_timestamp"),
    coalesce(col("cpu_util_pct"), col("cpu_usage"), col("proc_load"))
        .alias("cpu_util"),
    when(col("temp_celsius").isNotNull(), col("temp_celsius"))
        .otherwise((col("temp_fahrenheit") - 32) * 5 / 9)
        .alias("temp_c"),
    col("_ingested_at"),
)

# Sanity check — cpu_util should never be null after unification
null_count = df_vendor_unified.filter(col("cpu_util").isNull()).count()
print(f"Unified rows : {df_vendor_unified.count():,}")
print(f"Null cpu_util: {null_count} (should be 0)")

df_vendor_unified.show(5)

# COMMAND ----------

# DBTITLE 1,Cell 6
from pyspark.sql.functions import broadcast

# GPS metadata has the region per device
# We map region → UTC offset to normalize all timestamps
# This is the bug that only shows up in multi-region production pipelines

region_tz_map = {
    "Singapore": "Asia/Singapore",
    "Frankfurt": "Europe/Berlin",
    "Mumbai":    "Asia/Kolkata",
    "Dallas":    "America/Chicago",
    "London":    "Europe/London",
}

# Build a region → timezone mapping DataFrame for the join
tz_rows = [(region, tz) for region, tz in region_tz_map.items()]
df_tz = spark.createDataFrame(tz_rows, ["region", "timezone"])

# Join GPS metadata with timezone map
df_gps = (
    spark.table("telecom_dev.bronze.gps_metadata")
    .select("device_id", "region", "lat", "lng")
    .join(broadcast(df_tz), on="region", how="left")
)

# Apply UTC correction to vendor telemetry
df_silver_vendor = (
    df_vendor_unified
    .join(broadcast(df_gps.select("device_id", "timezone", "region")), on="device_id", how="left")
    .withColumn(
        "event_utc",
        to_utc_timestamp(
            to_timestamp(col("event_timestamp")),
            col("timezone")
        )
    )
    # Data quality filters — physically impossible values get dropped
    .filter(col("cpu_util").between(0, 100))
    .filter(col("temp_c").between(-40, 120))
    .withColumn("_processed_at", current_timestamp())
)

print(f"Silver vendor rows (after quality filters): {df_silver_vendor.count():,}")
df_silver_vendor.show(5)

# COMMAND ----------

df_gps.show()

# COMMAND ----------

# NetFlow Silver
(
    df_netflow_deduped.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.silver.netflow_clean")
)

# Vendor telemetry Silver
(
    df_silver_vendor.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.silver.vendor_telemetry_clean")
)

# CRM tickets Silver — just standardize device_id casing, no other transforms
df_crm_silver = (
    spark.table("telecom_dev.bronze.crm_tickets")
    .withColumn(
        "device_id_clean",
        # Normalize all the mangled device IDs back to DEV-XXXXX uppercase format
        regexp_extract(col("device_id_raw"), r"(\d{5})", 1)
    )
    .withColumn("_processed_at", current_timestamp())
)

(
    df_crm_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.silver.crm_tickets_clean")
)

print("All Silver tables written ✅")

# COMMAND ----------

print("=== SILVER LAYER SUMMARY ===\n")
silver_tables = [
    "netflow_clean",
    "vendor_telemetry_clean",
    "crm_tickets_clean",
]

for t in silver_tables:
    count = spark.table(f"telecom_dev.silver.{t}").count()
    cols  = len(spark.table(f"telecom_dev.silver.{t}").columns)
    print(f"  silver.{t:30s}: {count:>8,} rows | {cols} columns")