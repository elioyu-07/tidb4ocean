#!/usr/bin/env python3
"""Persistent-client Iceberg benchmark for TiDB Lake versus Spark.

This script intentionally measures query execution after one warm-up in each
engine.  Spark is run with the Iceberg REST catalog and the same MinIO endpoint
as the Lake TiDB release-gate stack.  It records result hashes plus the
engine-specific file/byte facts that are available without invasive tracing.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import time
from typing import Any
from urllib.parse import urlparse

import boto3
import pymysql
from pyspark.sql import DataFrame, SparkSession

ITERATIONS = 7
CATALOG_URI = "http://127.0.0.1:28181"
S3_ENDPOINT = "http://127.0.0.1:19010"
S3_BUCKET = "warehouse"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"

SCENARIOS: dict[str, tuple[str, str]] = {
    "full_ordered": (
        "SELECT event_time,customer_key,payload FROM analytics.feature007_orders ORDER BY event_time",
        "SELECT event_time,customer_key,payload FROM lake.analytics.feature007_orders ORDER BY event_time",
    ),
    "transform_equal": (
        "SELECT event_time,customer_key,payload FROM analytics.feature007_orders WHERE event_time = 2026010101",
        "SELECT event_time,customer_key,payload FROM lake.analytics.feature007_orders WHERE event_time = 2026010101",
    ),
    "residual_filter": (
        "SELECT event_time,customer_key,payload FROM analytics.feature007_orders WHERE customer_key >= 5 ORDER BY customer_key",
        "SELECT event_time,customer_key,payload FROM lake.analytics.feature007_orders WHERE customer_key >= 5 ORDER BY customer_key",
    ),
    "count": (
        "SELECT COUNT(*) AS c FROM analytics.feature007_orders",
        "SELECT COUNT(*) AS c FROM lake.analytics.feature007_orders",
    ),
    "limit": (
        "SELECT event_time,customer_key,payload FROM analytics.feature007_orders ORDER BY event_time LIMIT 1",
        "SELECT event_time,customer_key,payload FROM lake.analytics.feature007_orders ORDER BY event_time LIMIT 1",
    ),
    "field_rename": (
        "SELECT customer_key,payload FROM analytics.feature007_orders WHERE customer_key = 5",
        "SELECT customer_key,payload FROM lake.analytics.feature007_orders WHERE customer_key = 5",
    ),
    "join_values": (
        "SELECT e.event_time,e.customer_key,e.payload FROM analytics.feature007_orders e JOIN (SELECT 1 AS id UNION ALL SELECT 5 AS id) n ON e.customer_key=n.id ORDER BY e.customer_key",
        "SELECT e.event_time,e.customer_key,e.payload FROM lake.analytics.feature007_orders e JOIN (SELECT 1 AS id UNION ALL SELECT 5 AS id) n ON e.customer_key=n.id ORDER BY e.customer_key",
    ),
    "snapshot_repeat": (
        "SELECT COUNT(*) AS c FROM analytics.feature007_orders",
        "SELECT COUNT(*) AS c FROM lake.analytics.feature007_orders",
    ),
}


def canonical_rows(rows: list[Any]) -> bytes:
    lines: list[str] = []
    for row in rows:
        values = tuple(row) if not isinstance(row, tuple) else row
        lines.append("\t".join("<NULL>" if value is None else str(value) for value in values))
    return ("\n".join(lines) + ("\n" if lines else "")).encode()


def summary(times: list[float], rows: list[Any]) -> dict[str, Any]:
    ordered = sorted(times)
    # Nearest-rank P95 is deterministic for this small repeated sample.
    p95 = ordered[max(0, min(len(ordered) - 1, int(len(ordered) * 0.95) - 1))]
    payload = canonical_rows(rows)
    return {
        "iterations": len(times),
        "times_ms": [round(value, 3) for value in times],
        "p50_ms": round(statistics.median(times), 3),
        "p95_ms": round(p95, 3),
        "rows": len(rows),
        "result_sha256": hashlib.sha256(payload).hexdigest(),
    }


def tidb_metrics(cur: Any) -> dict[str, Any]:
    cur.execute(
        """
        SELECT SELECTED_FILES, PRUNED_FILES, READ_FILES, `ROWS`, `BYTES`,
               SELECTED_ROW_GROUPS, PRUNED_ROW_GROUPS,
               RETAINED_UNCERTAIN_ROW_GROUPS, FINAL_STATE
        FROM information_schema.tidb_external_scan_metrics
        WHERE SOURCE_TABLE = 'feature007_orders'
        ORDER BY TABLE_ID DESC LIMIT 1
        """
    )
    row = cur.fetchone()
    if not row:
        return {}
    keys = (
        "selected_files",
        "pruned_files",
        "read_files",
        "source_rows",
        "source_bytes",
        "selected_row_groups",
        "pruned_row_groups",
        "retained_uncertain_row_groups",
        "final_state",
    )
    return dict(zip(keys, row))


def run_tidb(iterations: int) -> dict[str, Any]:
    conn = pymysql.connect(host="127.0.0.1", port=24000, user="root", database="test", autocommit=True)
    cur = conn.cursor()
    cur.execute("SET CATALOG = lake")
    result: dict[str, Any] = {}
    for name, (sql, _) in SCENARIOS.items():
        cur.execute(sql)
        cur.fetchall()  # warm-up
        times: list[float] = []
        rows: list[Any] = []
        metrics: dict[str, Any] = {}
        for _ in range(iterations):
            started = time.perf_counter()
            cur.execute(sql)
            current = list(cur.fetchall())
            times.append((time.perf_counter() - started) * 1000)
            rows = current
            metrics = tidb_metrics(cur)
        result[name] = {**summary(times, rows), **metrics}
    cur.close()
    conn.close()
    return result


def spark_bytes(files: list[str], client: Any) -> int | None:
    total = 0
    for path in files:
        parsed = urlparse(path)
        if parsed.scheme != "s3":
            return None
        head = client.head_object(Bucket=parsed.netloc, Key=parsed.path.lstrip("/"))
        total += int(head["ContentLength"])
    return total


def spark_scan_metrics(frame: DataFrame) -> dict[str, Any]:
    """Read Iceberg's BatchScan SQL metrics from the executed Spark plan."""
    plan = frame._jdf.queryExecution().executedPlan()  # pylint: disable=protected-access
    stack = [plan]
    while stack:
        node = stack.pop()
        if "AdaptiveSparkPlan" in node.nodeName():
            # The adaptive wrapper has no children until its final plan is
            # requested explicitly.
            stack.append(node.executedPlan())
            continue
        if "QueryStage" in node.nodeName():
            # AQE hides the exchange's child behind QueryStageExec.plan().
            try:
                stack.append(node.plan())
            except Exception:  # Spark minor versions may not expose plan().
                pass
        if "BatchScan" in node.nodeName():
            metrics: dict[str, int] = {}
            # Spark exposes this as a Scala immutable Map through Py4J.
            entries = node.metrics().iterator()
            while entries.hasNext():
                entry = entries.next()
                key = str(entry._1())
                metric = entry._2()
                name = str(metric.name().get())
                metrics[key] = int(metric.value())
                # Keep both the stable metric key and a readable label while
                # avoiding Spark-version-specific SQLMetric IDs.
                metrics[f"name:{name}"] = int(metric.value())
            return {
                "spark_result_files": metrics.get("resultDataFiles", 0),
                "spark_skipped_files": metrics.get("skippedDataFiles", 0),
                "spark_read_splits": metrics.get("numSplits", 0),
                "spark_output_rows": metrics.get("numOutputRows", 0),
                "spark_total_data_file_bytes": metrics.get("totalDataFileSize", 0),
                "spark_planning_ms": metrics.get("totalPlanningDuration", 0),
            }
        children = node.children().iterator()
        while children.hasNext():
            stack.append(children.next())
    return {}


def run_spark(iterations: int) -> dict[str, Any]:
    spark = (
        SparkSession.builder.appName("iceberg-spark-benchmark")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.rest.RESTCatalog")
        .config("spark.sql.catalog.lake.uri", CATALOG_URI)
        .config("spark.sql.catalog.lake.warehouse", "s3://warehouse")
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.s3.endpoint", S3_ENDPOINT)
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
        .config("spark.sql.catalog.lake.s3.access-key-id", S3_ACCESS_KEY)
        .config("spark.sql.catalog.lake.s3.secret-access-key", S3_SECRET_KEY)
        .config("spark.sql.catalog.lake.s3.region", "us-east-1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
    )
    result: dict[str, Any] = {}
    for name, (_, sql) in SCENARIOS.items():
        warmup_frame: DataFrame = spark.sql(sql)
        warmup_frame.collect()  # warm-up
        times: list[float] = []
        rows: list[Any] = []
        scan_metrics: dict[str, Any] = {}
        input_files_count = 0
        input_files_bytes: int | None = None
        for _ in range(iterations):
            # Build a fresh DataFrame so SQL metrics describe this execution
            # rather than accumulating values from a reused physical plan.
            frame = spark.sql(sql)
            started = time.perf_counter()
            rows = frame.collect()
            times.append((time.perf_counter() - started) * 1000)
            scan_metrics = spark_scan_metrics(frame)
            input_files = list(frame.inputFiles())
            input_files_count = len(input_files)
            input_files_bytes = spark_bytes(input_files, s3)
        result[name] = {
            **summary(times, rows),
            # DataSource V2's inputFiles() is empty for Iceberg; use the
            # Iceberg BatchScan metrics emitted by the executed plan instead.
            **scan_metrics,
            "input_files_api_count": input_files_count,
            "input_files_api_bytes": input_files_bytes,
        }
    spark.stop()
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--iterations", type=int, default=ITERATIONS)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    payload = {
        "environment": {
            "spark": "3.5.3",
            "iceberg": "1.5.2",
            "catalog": CATALOG_URI,
            "s3": S3_ENDPOINT,
            "snapshot": "5213707435378026890",
        },
        "iterations": args.iterations,
        "tidb": run_tidb(args.iterations),
        "spark": run_spark(args.iterations),
    }
    with open(args.output, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
    print(json.dumps(payload, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
