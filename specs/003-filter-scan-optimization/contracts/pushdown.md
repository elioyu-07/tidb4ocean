# Contract: Pushdown Negotiation and Residual Evaluation

## Inputs

The planner supplies one `PushdownRequest`, a validated `PinnedSnapshotContext`,
connector `CapabilitySet`, query/instance resource permits, and cancellation
context. The connector must not reload Catalog metadata or substitute a newer
Snapshot.

## Negotiation

1. Projection, filter, limit, and metadata operations are considered independently.
2. Accepted operations must be a safe subset of the request and preserve SQL
   types, NULL semantics, collation behavior, and result ownership.
3. Rejected or partially accepted predicates are represented in
   `NegotiatedPushdown.residual_filter`; the full residual expression remains
   evaluated by TiDB before rows are successful.
4. A connector must report accepted operations and fallback reasons; it must not
   claim pushdown merely because a request was received.
5. A filter accepted for pruning does not guarantee row-level enforcement
   before decoding stops. Only unfiltered scans can use the current raw
   source limit. Keep OFFSET and the final LIMIT above TiDB residual evaluation,
   including when the residual has no serialized filter text.

## Predicate baseline

The initial connector-independent baseline covers simple literal comparisons,
`IS NULL`/`IS NOT NULL`, conjunctions, and predicates expressible through a
validated partition transform or file/row-group statistic. Functions, unsafe
casts/collations, correlated expressions, and unsupported disjunctions remain
residual unless a connector explicitly declares safe support.

## Failure and cancellation

- Schema/Snapshot/identity mismatch fails closed before data delivery.
- Missing or unsupported conversion falls back to residual evaluation.
- Metadata corruption or unsafe validation returns a classified error rather than
  silently pruning.
- Cancellation stops negotiation/residual evaluation and releases all permits.
- Early LIMIT close is idempotent and must not publish successful partial metrics
  as a complete scan.
