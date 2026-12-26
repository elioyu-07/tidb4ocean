# Contract: Join Diagnostics

EXPLAIN/metrics expose the selected join method, build/probe side, estimated and actual rows, memory budget, key-set count/bytes, source rows/bytes, accepted/rejected pushdown, rejected alternatives, stale-statistics marker, and a stable fallback reason. Diagnostics never include credentials, signed URLs, raw key values, or secrets.
