# Databricks notebook source
# Always set catalog first
spark.sql("USE CATALOG telecom_dev")
spark.sql("USE SCHEMA bronze")

SOURCE_PATH = "/Volumes/telecom_dev/raw_ingestion/source_data"
BRONZE_PATH = "telecom_dev.bronze"

# COMMAND ----------

from pyspark.sql.functions import (
    current_timestamp, input_file_name, lit, col
)
from pyspark.sql.types import StringType, StructType, StructField

# COMMAND ----------

# SNMP arrives as raw unstructured text - store exactly as-is
# We only add _ingested_at and _source_file as audit columns
# NEVER parse or transform here - that's Silver's job

df_snmp_bronze = (
    spark.read
    .text(f"{SOURCE_PATH}/snmp_traps_raw/")
    .withColumnRenamed("value", "raw_line")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_source_system", lit("snmp"))
)

(
    df_snmp_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.bronze.snmp_traps")
)

print(f"SNMP Bronze rows: {df_snmp_bronze.count():,}")
display(df_snmp_bronze)

# COMMAND ----------

# NetFlow is JSON but we store as raw string in Bronze
# Duplicates are intentionally kept - dedup happens in Silver

df_netflow_bronze = (
    spark.read
    .text(f"{SOURCE_PATH}/netflow_raw/")
    .withColumnRenamed("value", "raw_line")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_source_system", lit("netflow"))
)

(
    df_netflow_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.bronze.netflow_records")
)

print(f"NetFlow Bronze rows: {df_netflow_bronze.count():,}")
df_netflow_bronze.show(3, truncate=80)

# COMMAND ----------

# 3 different vendor schemas all land in one table as raw JSON strings
# Schema unification happens in Silver - not here

df_vendor_bronze = (
    spark.read
    .text(f"{SOURCE_PATH}/vendor_api_raw/")
    .withColumnRenamed("value", "raw_line")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_source_system", lit("vendor_api"))
)

(
    df_vendor_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.bronze.vendor_telemetry")
)

print(f"Vendor API Bronze rows: {df_vendor_bronze.count():,}")
df_vendor_bronze.show(3, truncate=80)

# COMMAND ----------

# CSV with header - store with inferred schema but no cleaning
df_crm_bronze = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{SOURCE_PATH}/crm_tickets_raw/")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_source_system", lit("crm"))
)

(
    df_crm_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.bronze.crm_tickets")
)

print(f"CRM Bronze rows: {df_crm_bronze.count():,}")
df_crm_bronze.show(3, truncate=80)

# COMMAND ----------

df_gps_bronze = (
    spark.read
    .json(f"{SOURCE_PATH}/gps_metadata/")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_source_system", lit("gps"))
)

(
    df_gps_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.bronze.gps_metadata")
)

print(f"GPS Bronze rows: {df_gps_bronze.count():,}")
df_gps_bronze.show(3, truncate=80)

# COMMAND ----------

print("=== BRONZE LAYER SUMMARY ===\n")
tables = ["snmp_traps", "netflow_records", "vendor_telemetry", "crm_tickets", "gps_metadata"]

for t in tables:
    count = spark.table(f"telecom_dev.bronze.{t}").count()
    cols = len(spark.table(f"telecom_dev.bronze.{t}").columns)
    print(f"  bronze.{t:25s}: {count:>8,} rows | {cols} columns")