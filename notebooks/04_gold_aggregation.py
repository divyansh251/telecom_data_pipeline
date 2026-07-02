# Databricks notebook source
spark.sql("USE CATALOG telecom_dev")
spark.sql("USE SCHEMA gold")

from pyspark.sql.functions import (
    avg, stddev, count, max, min, when,
    col, current_timestamp, window
)
from pyspark.sql import Window

# COMMAND ----------

# rangeBetween uses seconds — more accurate than rowsBetween
# for irregular telemetry (devices don't emit on a fixed schedule)
# 86400 = 24 hours in seconds

w24 = (
    Window
    .partitionBy("device_id")
    .orderBy(col("event_utc").cast("long"))
    .rangeBetween(-86400, 0)
)

df_features = (
    spark.table("telecom_dev.silver.vendor_telemetry_clean")
    .withColumn("cpu_avg_24h",    avg("cpu_util").over(w24))
    .withColumn("cpu_stddev_24h", stddev("cpu_util").over(w24))
    .withColumn("cpu_max_24h",    max("cpu_util").over(w24))
    .withColumn("temp_avg_24h",   avg("temp_c").over(w24))
    .withColumn("temp_max_24h",   max("temp_c").over(w24))
    .withColumn("temp_spike_flag",
        when(col("temp_c") > 85, 1).otherwise(0))
    .withColumn("high_cpu_flag",
        when(col("cpu_util") > 90, 1).otherwise(0))
    .withColumn("_processed_at",  current_timestamp())
)

print(f"Feature rows: {df_features.count():,}")
df_features.show(5)

# COMMAND ----------

# Aggregate to one row per device — this is what the dashboard queries
# One row per device = fast, cheap dashboard queries

df_device_kpi = (
    spark.table("telecom_dev.silver.vendor_telemetry_clean")
    .groupBy("device_id", "region")
    .agg(
        avg("cpu_util")         .alias("cpu_avg_overall"),
        max("cpu_util")         .alias("cpu_peak"),
        stddev("cpu_util")      .alias("cpu_stddev"),
        avg("temp_c")           .alias("temp_avg"),
        max("temp_c")           .alias("temp_peak"),
        count("*")              .alias("total_events"),
        count(
            when(col("cpu_util") > 90, 1)
        )                       .alias("high_cpu_events"),
        count(
            when(col("temp_c") > 85, 1)
        )                       .alias("temp_spike_events"),
    )
    .withColumn("high_cpu_pct",
        (col("high_cpu_events") / col("total_events") * 100))
    .withColumn("_processed_at", current_timestamp())
)

print(f"Device KPI rows: {df_device_kpi.count():,}")
df_device_kpi.show(10)

# COMMAND ----------

# Aggregate to one row per device — this is what the dashboard queries
# One row per device = fast, cheap dashboard queries

df_device_kpi = (
    spark.table("telecom_dev.silver.vendor_telemetry_clean")
    .groupBy("device_id", "region")
    .agg(
        avg("cpu_util")         .alias("cpu_avg_overall"),
        max("cpu_util")         .alias("cpu_peak"),
        stddev("cpu_util")      .alias("cpu_stddev"),
        avg("temp_c")           .alias("temp_avg"),
        max("temp_c")           .alias("temp_peak"),
        count("*")              .alias("total_events"),
        count(
            when(col("cpu_util") > 90, 1)
        )                       .alias("high_cpu_events"),
        count(
            when(col("temp_c") > 85, 1)
        )                       .alias("temp_spike_events"),
    )
    .withColumn("high_cpu_pct",
        (col("high_cpu_events") / col("total_events") * 100))
    .withColumn("_processed_at", current_timestamp())
)

print(f"Device KPI rows: {df_device_kpi.count():,}")
df_device_kpi.show(10)

# COMMAND ----------

df_traffic_kpi = (
    spark.table("telecom_dev.silver.netflow_clean")
    .groupBy("device_id", "protocol")
    .agg(
        avg("bytes_in")     .alias("avg_bytes_in"),
        avg("bytes_out")    .alias("avg_bytes_out"),
        max("bytes_in")     .alias("peak_bytes_in"),
        count("*")          .alias("flow_count"),
    )
    .withColumn("_processed_at", current_timestamp())
)

print(f"Traffic KPI rows: {df_traffic_kpi.count():,}")
df_traffic_kpi.show(10)

# COMMAND ----------

(
    df_features.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.gold.device_features_24h")
)

(
    df_device_kpi.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.gold.device_health_kpi")
)

(
    df_traffic_kpi.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("telecom_dev.gold.traffic_kpi")
)

print("Gold tables written ✅")

# COMMAND ----------

from pyspark.sql.functions import count

print("=== GOLD LAYER SUMMARY ===\n")

gold_tables = ["device_features_24h", "device_health_kpi", "traffic_kpi"]
for t in gold_tables:
    row_count = spark.table(f"telecom_dev.gold.{t}").count()
    cols  = len(spark.table(f"telecom_dev.gold.{t}").columns)
    print(f"  gold.{t:30s}: {row_count:>8,} rows | {cols} columns")

# Real insight — top 5 most stressed devices right now
print("\n=== TOP 5 HIGH-STRESS DEVICES ===\n")
(
    spark.table("telecom_dev.gold.device_health_kpi")
    .orderBy(col("cpu_avg_overall").desc())
    .select("device_id", "region", "cpu_avg_overall",
            "cpu_peak", "temp_peak", "high_cpu_pct")
    .show(5)
)

# Region-level summary
print("\n=== STRESS BY REGION ===\n")
(
    spark.table("telecom_dev.gold.device_health_kpi")
    .groupBy("region")
    .agg(
        avg("cpu_avg_overall").alias("avg_cpu"),
        max("cpu_peak")       .alias("worst_cpu_peak"),
        avg("high_cpu_pct")   .alias("avg_high_cpu_pct"),
        count("*")            .alias("device_count")
    )
    .orderBy(col("avg_cpu").desc())
    .show()
)