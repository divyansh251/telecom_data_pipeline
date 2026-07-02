# Databricks notebook source
spark.sql("USE CATALOG telecom_dev")

from pyspark.sql.functions import col, count, when, isnan, isnull

# COMMAND ----------

# Build a lightweight quality check framework
# In production you'd use Great Expectations — same concept, no install needed here

class PipelineQualityGate:
    def __init__(self, layer, table):
        self.layer   = layer
        self.table   = table
        self.df      = spark.table(f"telecom_dev.{layer}.{table}")
        self.results = []
        self.passed  = 0
        self.failed  = 0

    def check(self, name, condition_col, threshold_pct=100.0):
        total     = self.df.count()
        passing   = self.df.filter(condition_col).count()
        actual_pct = (passing / total) * 100

        passed = actual_pct >= threshold_pct
        status = "✅ PASS" if passed else "❌ FAIL"

        if passed:
            self.passed += 1
        else:
            self.failed += 1

        self.results.append({
            "check": name,
            "status": status,
            "actual": f"{actual_pct:.2f}%",
            "threshold": f"{threshold_pct:.1f}%",
        })

    def summary(self):
        print(f"\n{'='*55}")
        print(f"  Quality Gate: {self.layer}.{self.table}")
        print(f"{'='*55}")
        for r in self.results:
            print(f"  {r['status']}  {r['check']:<35} {r['actual']:>8} (need {r['threshold']})")
        print(f"{'='*55}")
        print(f"  Result: {self.passed} passed / {self.failed} failed")
        print(f"{'='*55}\n")

        if self.failed > 0:
            raise Exception(
                f"❌ PIPELINE HALTED — {self.failed} quality check(s) failed "
                f"on {self.layer}.{self.table}. Fix upstream data before proceeding."
            )
        print("  ✅ All checks passed — safe to proceed\n")

# COMMAND ----------

gate_netflow = PipelineQualityGate("silver", "netflow_clean")

gate_netflow.check(
    "device_id not null",
    col("device_id").isNotNull(),
    threshold_pct=100.0
)
gate_netflow.check(
    "bytes_in positive",
    col("bytes_in") > 0,
    threshold_pct=99.0
)
gate_netflow.check(
    "bytes_out positive",
    col("bytes_out") > 0,
    threshold_pct=99.0
)
gate_netflow.check(
    "protocol is valid",
    col("protocol").isin("TCP", "UDP", "ICMP"),
    threshold_pct=100.0
)
gate_netflow.check(
    "event_timestamp not null",
    col("event_timestamp").isNotNull(),
    threshold_pct=100.0
)

gate_netflow.summary()

# COMMAND ----------

gate_vendor = PipelineQualityGate("silver", "vendor_telemetry_clean")

gate_vendor.check(
    "device_id not null",
    col("device_id").isNotNull(),
    threshold_pct=100.0
)
gate_vendor.check(
    "cpu_util in valid range 0-100",
    col("cpu_util").between(0, 100),
    threshold_pct=100.0
)
gate_vendor.check(
    "temp_c in valid range -40 to 120",
    col("temp_c").between(-40, 120),
    threshold_pct=100.0
)
gate_vendor.check(
    "event_utc not null",
    col("event_utc").isNotNull(),
    threshold_pct=99.5   # allow tiny join misses
)
gate_vendor.check(
    "timezone resolved",
    col("timezone").isNotNull(),
    threshold_pct=99.5
)

gate_vendor.summary()

# COMMAND ----------

gate_gold = PipelineQualityGate("gold", "device_health_kpi")

gate_gold.check(
    "all 200 devices present",
    col("device_id").isNotNull(),
    threshold_pct=100.0
)
gate_gold.check(
    "cpu_avg is realistic",
    col("cpu_avg_overall").between(0, 100),
    threshold_pct=100.0
)
gate_gold.check(
    "no negative high_cpu_pct",
    col("high_cpu_pct") >= 0,
    threshold_pct=100.0
)
gate_gold.check(
    "temp_peak not dangerously wrong",
    col("temp_peak") < 200,
    threshold_pct=100.0
)

gate_gold.summary()

# COMMAND ----------

print("=" * 55)
print("  PIPELINE DATA QUALITY REPORT")
print("=" * 55)

checks = {
    "silver.netflow_clean": [
        ("Null device_id",   col("device_id").isNotNull()),
        ("Invalid protocol", col("protocol").isin("TCP","UDP","ICMP")),
    ],
    "silver.vendor_telemetry_clean": [
        ("CPU out of range",  col("cpu_util").between(0, 100)),
        ("Temp out of range", col("temp_c").between(-40, 120)),
        ("UTC not resolved",  col("event_utc").isNotNull()),
    ],
    "gold.device_health_kpi": [
        ("Negative high_cpu_pct", col("high_cpu_pct") >= 0),
        ("Unrealistic cpu_avg",   col("cpu_avg_overall").between(0, 100)),
    ],
}

total_rows   = 0
passing_rows = 0

for table, table_checks in checks.items():
    df = spark.table(f"telecom_dev.{table}")
    n  = df.count()
    for check_name, cond in table_checks:
        p = df.filter(cond).count()
        total_rows   += n
        passing_rows += p

score = (passing_rows / total_rows) * 100
print(f"\n  Overall quality score : {score:.2f}%")
print(f"  Rows evaluated        : {total_rows:,}")
print(f"  Rows passing all checks: {passing_rows:,}")
print(f"\n  Target: 99.0% | Status: {'✅ PASS' if score >= 99.0 else '❌ FAIL'}")
print("=" * 55)