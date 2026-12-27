# Acceptance gate (2026-12-28)
## external
ok  	github.com/pingcap/tidb/pkg/external	0.065s
ok  	github.com/pingcap/tidb/pkg/external/iceberg	0.064s
ok  	github.com/pingcap/tidb/pkg/external/parquet	0.051s
ok  	github.com/pingcap/tidb/pkg/external/scan	0.211s
## planner/executor focused
ok  	github.com/pingcap/tidb/pkg/planner/core	5.485s
ok  	github.com/pingcap/tidb/pkg/executor	17.818s
## race external
ok  	github.com/pingcap/tidb/pkg/external	1.192s
ok  	github.com/pingcap/tidb/pkg/external/iceberg	1.179s
ok  	github.com/pingcap/tidb/pkg/external/parquet	1.184s [no tests to run]
ok  	github.com/pingcap/tidb/pkg/external/scan	1.153s
## dependency
external dependency boundary: PASS
