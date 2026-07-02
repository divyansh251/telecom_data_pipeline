# Databricks notebook source
# Set the active catalog so all subsequent operations land in the right place
spark.sql("USE CATALOG telecom_dev")
spark.sql("USE SCHEMA raw_ingestion")
print(spark.catalog.listDatabases())

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic Telecom Data Generator
# MAGIC Generates messy, multi-vendor telemetry that mimics real production data:
# MAGIC nulls, inconsistent timestamp formats, duplicate schemas, duplicate NetFlow
# MAGIC records, and GPS outliers. Scale is controlled purely by `NUM_DEVICES` and
# MAGIC `NUM_DAYS` below — same code produces 1GB for dev or 500GB for the full run.

# COMMAND ----------

dbutils.widgets.text("num_devices", "200", "Number of devices")
dbutils.widgets.text("num_days", "1", "Days of telemetry")
dbutils.widgets.text("output_path", "/Volumes/telecom_dev/raw_ingestion/source_data", "Output base path")

NUM_DEVICES = int(dbutils.widgets.get("num_devices"))
NUM_DAYS = int(dbutils.widgets.get("num_days"))
OUTPUT_PATH = dbutils.widgets.get("output_path")

# Dev defaults (200 devices, 1 day) produce roughly 1-2GB total across all sources.
# For the full run later, you'll bump these to something like 5000 devices, 14 days.

# COMMAND ----------

import random
import json
import string
from datetime import datetime, timedelta
from pyspark.sql import Row

random.seed(42)

VENDORS = ["Cisco", "Juniper", "Nokia"]
REGIONS = [
    ("Singapore", 1.3521, 103.8198),
    ("Frankfurt", 50.1109, 8.6821),
    ("Mumbai", 19.0760, 72.8777),
    ("Dallas", 32.7767, -96.7970),
    ("London", 51.5074, -0.1278),
]

# COMMAND ----------

# MAGIC %md ## 1. Device registry (drives realistic joins later)

# COMMAND ----------

devices = []
for i in range(NUM_DEVICES):
    region_name, lat, lng = random.choice(REGIONS)
    # Inject GPS outliers ~1% of the time (bad sensor / bad ingestion)
    if random.random() < 0.01:
        lat, lng = lat * random.uniform(2, 5), lng * random.uniform(2, 5)
    devices.append({
        "device_id": f"DEV-{i:05d}",
        "vendor": random.choice(VENDORS),
        "region": region_name,
        "lat": lat,
        "lng": lng,
    })

devices_df = spark.createDataFrame(devices)
spark.catalog.setCurrentDatabase('default'); devices_df.write.mode("overwrite").json(f"{OUTPUT_PATH}/gps_metadata/")
print(f"GPS metadata written: {len(devices)} devices")

# COMMAND ----------

# MAGIC %md ## 2. SNMP traps — raw text, nested OID strings, 11 timestamp formats, no schema

# COMMAND ----------

TIMESTAMP_FORMATS = [
    "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M", "%m-%d-%Y %I:%M %p",
    "%Y%m%d%H%M%S", "%d-%b-%Y %H:%M:%S", "%Y/%m/%d %H:%M:%S",
    "%b %d %Y %H:%M", "%H:%M:%S %d.%m.%Y", "%Y-%m-%dT%H:%M:%S",
    "%d %B %Y %H:%M", "%m/%d/%y %H:%M:%S",
]



# COMMAND ----------

print(devices)

# COMMAND ----------

def random_ts(base_time):
    offset_min = random.randint(0, NUM_DAYS * 24 * 60)
    ts = base_time + timedelta(minutes=offset_min)
    fmt = random.choice(TIMESTAMP_FORMATS)
    return ts.strftime(fmt)

def snmp_line(device):
    ts = random_ts(datetime(2026, 1, 1))
    oid = ".".join(str(random.randint(0, 999)) for _ in range(8))
    # ~5% of lines missing a field entirely (the "47 nulls" problem from the blog)
    value = "" if random.random() < 0.05 else str(random.randint(0, 100))
    return f"{ts}|{device['device_id']}|OID:{oid}|VAL:{value}"

snmp_rows = []
for device in devices:
    for _ in range(NUM_DAYS * 200):
        snmp_rows.append((snmp_line(device),))

snmp_df = spark.createDataFrame(snmp_rows, ["raw_line"])
snmp_df.write.mode("overwrite").text(f"{OUTPUT_PATH}/snmp_traps_raw")
print("SNMP traps written")


# COMMAND ----------

# COMMAND ----------

# MAGIC %md ## 3. NetFlow records — JSON, ~15% intentional duplication

# COMMAND ----------

def netflow_record(device, event_ts):
    return {
        "device_id": device["device_id"],
        "event_timestamp": event_ts,
        "bytes_in": random.randint(1000, 500000),
        "bytes_out": random.randint(1000, 500000),
        "protocol": random.choice(["TCP", "UDP", "ICMP"]),
    }

def netflow_batch(device):
    base = datetime(2026, 1, 1)
    records = []
    for _ in range(NUM_DAYS * 300):
        offset_min = random.randint(0, NUM_DAYS * 24 * 60)
        ts = (base + timedelta(minutes=offset_min)).isoformat()
        rec = netflow_record(device, ts)
        records.append(rec)
        if random.random() < 0.15:  # duplicate packet
            records.append(dict(rec))
    return records

netflow_rows = []
for device in devices:
    base = datetime(2026, 1, 1)
    for _ in range(NUM_DAYS * 300):
        offset_min = random.randint(0, NUM_DAYS * 24 * 60)
        ts = (base + timedelta(minutes=offset_min)).isoformat()
        rec = netflow_record(device, ts)
        netflow_rows.append((json.dumps(rec),))
        if random.random() < 0.15:
            netflow_rows.append((json.dumps(dict(rec)),))

netflow_df = spark.createDataFrame(netflow_rows, ["raw_line"])
netflow_df.write.mode("overwrite").text(f"{OUTPUT_PATH}/netflow_raw")
print("NetFlow records written")

# COMMAND ----------


# COMMAND ----------

# COMMAND ----------

# MAGIC %md ## 4. Vendor API data — 3 different schemas for the same fields

def vendor_record(device):
    base = datetime(2026, 1, 1)
    offset_min = random.randint(0, NUM_DAYS * 24 * 60)
    ts = (base + timedelta(minutes=offset_min)).isoformat()
    cpu = round(random.uniform(5, 99), 1)
    temp_c = round(random.uniform(20, 90), 1)

    if device["vendor"] == "Cisco":
        return {"device_id": device["device_id"], "event_timestamp": ts,
                "cpu_util_pct": cpu, "temp_celsius": temp_c}
    elif device["vendor"] == "Juniper":
        return {"device_id": device["device_id"], "event_timestamp": ts,
                "cpu_usage": cpu, "temp_fahrenheit": round(temp_c * 9 / 5 + 32, 1)}
    else:  # Nokia
        return {"deviceId": device["device_id"], "eventTimestamp": ts,
                "proc_load": cpu, "temp_celsius": temp_c}

vendor_rows = []
for device in devices:
    for _ in range(NUM_DAYS * 150):
        vendor_rows.append((json.dumps(vendor_record(device)),))

vendor_df = spark.createDataFrame(vendor_rows, ["raw_line"])
vendor_df.write.mode("overwrite").text(f"{OUTPUT_PATH}/vendor_api_raw")
print("Vendor API data written")

# COMMAND ----------

# MAGIC %md ## 5. CRM tickets — free-text CSV, inconsistent device IDs

# COMMAND ----------

# COMMAND ----------


def messy_device_id(device_id):
    # Simulate humans/support tools mangling the device ID ~20% of the time
    r = random.random()
    if r < 0.07:
        return device_id.lower()
    elif r < 0.14:
        return device_id.replace("DEV-", "device_")
    elif r < 0.20:
        return device_id.replace("-", "")
    return device_id

ticket_texts = [
    "Customer reports intermittent connectivity drops",
    "High latency observed during peak hours",
    "Device unresponsive, escalated to NOC",
    "Packet loss reported on affected link",
    "Temperature alarm triggered, on-site check requested",
]

tickets = []
for i, d in enumerate(random.sample(devices, min(len(devices), max(10, NUM_DEVICES // 5)))):
    tickets.append(Row(
        ticket_id=f"TCK-{i:06d}",
        device_id_raw=messy_device_id(d["device_id"]),
        opened_at=random_ts(datetime(2026, 1, 1)),
        description=random.choice(ticket_texts),
    ))

spark.createDataFrame(tickets).write.mode("overwrite").option("header", True) \
    .csv(f"{OUTPUT_PATH}/crm_tickets_raw")
print(f"CRM tickets written: {len(tickets)} rows")

# COMMAND ----------

# COMMAND ----------

# MAGIC %md ## 6. Sanity check sizes

# COMMAND ----------

for folder in ["snmp_traps_raw", "netflow_raw", "vendor_api_raw", "crm_tickets_raw", "gps_metadata"]:
    files = dbutils.fs.ls(f"{OUTPUT_PATH}/{folder}")
    total_bytes = sum(f.size for f in files)
    print(f"{folder}: {total_bytes / 1e6:.1f} MB")
    print(len(files))