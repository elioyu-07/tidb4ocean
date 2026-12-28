#!/usr/bin/env python3
"""Three-way benchmark for the pinned cancel_orders Iceberg snapshot.

Usage:
  python3 benchmark_columnar_real.py --engine tidb --port 24000 --iterations 3
  python3 benchmark_columnar_real.py --engine spark --iterations 3
"""
from __future__ import annotations
import argparse, hashlib, json, statistics, time
from typing import Any
import pymysql

CASES = {
    "equality_hit": "SELECT COUNT(*), SUM(id) FROM lake.analytics.cancel_orders WHERE id=2000004",
    "equality_miss": "SELECT COUNT(*), SUM(id) FROM lake.analytics.cancel_orders WHERE id=12345678",
    "broad_range": "SELECT COUNT(*), SUM(id) FROM lake.analytics.cancel_orders WHERE id>=50000",
    "selective_range": "SELECT COUNT(*), SUM(id) FROM lake.analytics.cancel_orders WHERE id>=1500000",
    "full_sum": "SELECT SUM(id) FROM lake.analytics.cancel_orders",
    "projection_sum": "SELECT SUM(id) FROM lake.analytics.cancel_orders WHERE id>=50000",
    "limit100_count": "SELECT COUNT(*) FROM (SELECT id FROM lake.analytics.cancel_orders LIMIT 100) p",
    "residual_sum": "SELECT SUM(id) FROM lake.analytics.cancel_orders WHERE (id+0)>=50000",
    "group10": "SELECT id%10,COUNT(*),SUM(id) FROM lake.analytics.cancel_orders WHERE id>=50000 GROUP BY id%10 ORDER BY id%10",
}

def digest(rows: list[Any]) -> str:
    payload = "\n".join("\t".join("<NULL>" if x is None else str(x) for x in row) for row in rows).encode()
    return hashlib.sha256(payload).hexdigest()

def run_tidb(port: int, iterations: int) -> dict[str, Any]:
    conn = pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=True)
    cur = conn.cursor(); cur.execute("SET CATALOG = lake")
    out: dict[str, Any] = {}
    for name, sql in CASES.items():
        cur.execute(sql); cur.fetchall()
        times=[]; rows=[]
        for _ in range(iterations):
            started=time.perf_counter(); cur.execute(sql); rows=list(cur.fetchall()); times.append((time.perf_counter()-started)*1000)
        out[name]={"p50_ms":round(statistics.median(times),3),"p95_ms":round(max(times),3),"rows":len(rows),"result_sha256":digest(rows),"times_ms":[round(x,3) for x in times]}
    cur.close(); conn.close(); return out

def run_spark(iterations: int) -> dict[str, Any]:
    from pyspark.sql import SparkSession
    spark=(SparkSession.builder.appName("columnar-cancel-orders")
        .master("local[2]")
        .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake","org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.catalog-impl","org.apache.iceberg.rest.RESTCatalog")
        .config("spark.sql.catalog.lake.uri","http://127.0.0.1:28181")
        .config("spark.sql.catalog.lake.warehouse","s3://warehouse")
        .config("spark.sql.catalog.lake.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.s3.endpoint","http://127.0.0.1:19010")
        .config("spark.sql.catalog.lake.s3.path-style-access","true")
        .config("spark.sql.catalog.lake.s3.access-key-id","minioadmin")
        .config("spark.sql.catalog.lake.s3.secret-access-key","minioadmin")
        .config("spark.sql.catalog.lake.s3.region","us-east-1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR"); out={}
    for name, sql in CASES.items():
        frame=spark.sql(sql); frame.collect(); times=[]; rows=[]
        for _ in range(iterations):
            started=time.perf_counter(); rows=[tuple(r) for r in spark.sql(sql).collect()]; times.append((time.perf_counter()-started)*1000)
        out[name]={"p50_ms":round(statistics.median(times),3),"p95_ms":round(max(times),3),"rows":len(rows),"result_sha256":digest(rows),"times_ms":[round(x,3) for x in times]}
    spark.stop(); return out

def main() -> None:
    parser=argparse.ArgumentParser(); parser.add_argument("--engine",choices=["tidb","spark"],required=True); parser.add_argument("--port",type=int,default=24000); parser.add_argument("--iterations",type=int,default=3); parser.add_argument("--output")
    args=parser.parse_args(); result=run_tidb(args.port,args.iterations) if args.engine=="tidb" else run_spark(args.iterations)
    payload={"engine":args.engine,"port":args.port if args.engine=="tidb" else None,"iterations":args.iterations,"snapshot":"2937385032606762685","table":"analytics.cancel_orders","cases":result}
    encoded=json.dumps(payload,indent=2); print(encoded)
    if args.output: open(args.output,"w").write(encoded+"\n")
if __name__ == "__main__": main()
