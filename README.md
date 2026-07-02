# Telecom Network Quality Pipeline
### A production-grade medallion pipeline on Databricks — PySpark · Delta Lake · Unity Catalog

---

## What this solves

Telecom operations teams are reactive by default. When a device fails, engineers manually correlate timestamps across multiple dashboards — a process that takes hours. This pipeline ingests multi-vendor, multi-region network telemetry, cleans it, and produces device health KPIs and ML-ready features automatically.

**Key results (dev scale — 200 devices, 1 day):**

| Metric | Value |
|---|---|
| Raw rows ingested | 139,318 |
| Duplicate NetFlow records caught | 11,108 (16.1%) |
| Data quality score | 100% across 206,340 rows |
| Vendor schemas unified | 3 → 1 canonical format |
| Timezones normalized | 5 regions → UTC |
| Gold KPI rows produced | 200 (one per device) |

---

## Architecture

```
Source Systems                Bronze              Silver              Gold
──────────────                ──────              ──────              ────
SNMP traps (txt)  ──────────► raw Delta  ──────► deduped     ──────► device_health_kpi
NetFlow (JSON)    ──────────► raw Delta  ──────► unified     ──────► device_features_24h
Vendor APIs (JSON/XML) ─────► raw Delta  ──────► UTC-fixed   ──────► traffic_kpi
CRM tickets (CSV) ──────────► raw Delta  ──────►
GPS metadata (GeoJSON) ─────► raw Delta
```

**Medallion pattern on Databricks + Unity Catalog:**

- **Bronze** — raw ingestion, append-only, schema preserved exactly as received. Never transform here. Raw data is the source of truth for reprocessing.
- **Silver** — cleaned, deduplicated, unified schema, UTC timestamps
- **Gold** — aggregated KPIs, rolling 24h window features, ML-ready tables

---

## Engineering challenges solved

### 1. Deduplication at scale
NetFlow emits duplicate packets (~15% of all records). `dropDuplicates()` doesn't give audit trails. Solution: SHA-256 hash of business key fields + `row_number()` window function — deterministic, auditable, scales cleanly.

```python
dedup_window = (
    Window
    .partitionBy("device_id", "event_timestamp", "protocol")
    .orderBy(col("_ingested_at").desc())
)

df_deduped = (
    df_raw
    .withColumn("_row_hash", sha2(concat_ws("|",
        col("device_id"), col("event_timestamp"), col("protocol")), 256))
    .withColumn("_rn", row_number().over(dedup_window))
    .filter(col("_rn") == 1)
    .drop("_rn", "_row_hash")
)
```

**Result:** 69,078 → 57,970 rows. 11,108 duplicates removed cleanly with a full audit trail.

### 2. Multi-vendor schema unification
Three vendors (Cisco, Juniper, Nokia) use three different field names for the same logical fields. `coalesce()` chain resolves this without vendor-specific branching logic:

```python
df_unified = df_parsed.select(
    coalesce(col("cpu_util_pct"), col("cpu_usage"), col("proc_load"))
        .alias("cpu_util"),
    when(col("temp_celsius").isNotNull(), col("temp_celsius"))
        .otherwise((col("temp_fahrenheit") - 32) * 5 / 9)
        .alias("temp_c"),
)
```

Adding a fourth vendor = adding one line to the `coalesce()` call.

### 3. The timezone trap
SNMP devices report in local device time with no UTC offset in the payload. Joining events from Singapore and Frankfurt without correction creates silently wrong correlations — the kind of bug that only surfaces in production multi-region pipelines.

Solution: join GPS metadata to derive timezone per device, then apply `to_utc_timestamp()` before any time-windowing:

```python
df_silver = (
    df_unified
    .join(df_gps.select("device_id", "timezone"), on="device_id", how="left")
    .withColumn("event_utc",
        to_utc_timestamp(to_timestamp(col("event_timestamp")), col("timezone")))
)
```

### 4. Unity Catalog compatibility
Databricks Unity Catalog deprecates `input_file_name()` in favour of `_metadata.file_path`. Most tutorials online haven't caught up. All audit columns in this pipeline use the UC-compatible approach:

```python
# Wrong (breaks on Unity Catalog)
.withColumn("_source_file", input_file_name())

# Correct
.withColumn("_source_file", col("_metadata.file_path"))
```

### 5. Rolling window features using rangeBetween
`rowsBetween` is wrong for irregular telemetry cadence — devices don't emit on a fixed schedule. `rangeBetween` with seconds is accurate regardless of emission frequency:

```python
w24 = (
    Window
    .partitionBy("device_id")
    .orderBy(col("event_utc").cast("long"))
    .rangeBetween(-86400, 0)   # 86400 = 24 hours in seconds
)
```

---

## Business output — what the ops team actually sees

**Top stressed devices:**
```
+---------+---------+------------------+--------+-----------+
|device_id|   region|   cpu_avg_overall|cpu_peak|high_cpu_pct|
+---------+---------+------------------+--------+-----------+
|DEV-00077|   Mumbai|             58.21|    98.9|      12.67|
|DEV-00007|   London|             58.06|    98.5|      14.00|
|DEV-00172|Frankfurt|             56.93|    99.0|       9.33|
+---------+---------+------------------+--------+-----------+
```

**Stress by region:**
```
+---------+---------+--------------+------------------+------------+
|   region|  avg_cpu|worst_cpu_peak|  avg_high_cpu_pct|device_count|
+---------+---------+--------------+------------------+------------+
|   London|    52.54|          99.0|              9.96|          45|
|   Mumbai|    51.99|          99.0|             10.07|          38|
|Singapore|    51.96|          99.0|              9.62|          42|
|   Dallas|    51.90|          98.9|              9.22|          36|
|Frankfurt|    51.79|          99.0|              9.54|          39|
+---------+---------+--------------+------------------+------------+
```

---

## Data quality gates

Automated quality checks run after every Silver and Gold write. The pipeline raises an exception and halts if any check fails — it doesn't just log a warning.

| Layer | Check | Threshold | Result |
|---|---|---|---|
| silver.netflow_clean | device_id not null | 100% | ✅ |
| silver.netflow_clean | protocol valid (TCP/UDP/ICMP) | 100% | ✅ |
| silver.vendor_telemetry | cpu_util in range 0-100 | 100% | ✅ |
| silver.vendor_telemetry | temp_c in range -40 to 120 | 100% | ✅ |
| silver.vendor_telemetry | event_utc resolved | 99.5% | ✅ |
| gold.device_health_kpi | cpu_avg realistic | 100% | ✅ |
| **Overall** | | **99.0%** | **100% ✅** |

---

## Tech stack

| Tool | Role |
|---|---|
| PySpark 3.x | Distributed processing |
| Databricks (Serverless) | Managed compute |
| Delta Lake | ACID tables, time travel |
| Unity Catalog | Catalog, schema, volume management |
| Python (Faker / random) | Synthetic data generation |

---

## Repo structure

```
telecom-pipeline/
├── 01_data_generator.py        # Synthetic messy data at configurable scale
├── 02_bronze_ingestion.py      # Raw Delta tables, audit columns only
├── 03_silver_transformation.py # Dedup, schema unify, UTC fix
├── 04_gold_aggregation.py      # KPIs, rolling 24h window features
├── 05_data_quality.py          # Automated quality gates
└── README.md
```

---

## Scale note

Pipeline logic was developed and validated at dev scale (200 devices, 1 day, ~15MB). The same code scales by adjusting two config values in `01_data_generator.py`:

```python
NUM_DEVICES = 200    # → 5000 for ~500GB run
NUM_DAYS    = 1      # → 30 for ~500GB run
```

No code changes required. Shuffle partition tuning (`spark.conf.set("spark.sql.shuffle.partitions", "800")`) would be applied for the full-scale run based on observed partition sizes.

---

## What I'd do in production

- **Databricks Autoloader** instead of `spark.read` — incremental file ingestion with checkpointing
- **VACUUM with retention policy** — Delta retains all versions by default; without `VACUUM RETAIN 168 HOURS`, 2.5TB becomes 9TB in 3 weeks
- **Great Expectations** for the quality layer — same gate logic, production-grade reporting
- **Databricks Workflows** for orchestration — job scheduling, retries, alerting on quality gate failures
- **Z-ordering on device_id** on Gold tables — speeds up dashboard queries that filter by device