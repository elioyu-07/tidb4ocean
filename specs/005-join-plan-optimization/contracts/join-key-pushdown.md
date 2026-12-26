# Contract: Join-Key Pushdown

A connector may accept a bounded key-set request only when it advertises collection/semi-join capability and validates the pinned snapshot/schema. The request must include key type, deduplicated non-NULL values, byte/count limits, and cancellation context. Rejection or failure leaves the complete join predicate for TiDB and executes the ordinary HashJoin/IndexJoin path. No connector may return a partial key-filter result.
