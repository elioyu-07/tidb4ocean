# Contract: ScanSplit and ScanController

## Inputs

`ScanController.Start` receives one immutable `PinnedSnapshotContext`, a validated
list of `ScanSplit`s, a query `ResourceBudget`, an instance budget handle, and a
context for cancellation.

Each split must have a stable ID, the same source identity/schema/Snapshot as the
context, one supported typed range, and a unique result-owner token. A mismatch is
rejected before any reader opens or data is emitted.

## Lifecycle

1. Validate all splits and pin the statement context.
2. Admit work against query and instance budgets.
3. Open one reader for a split and read bounded batches.
4. Deliver batches in completion order; no global ordering guarantee.
5. Mark each delivered batch owned exactly once and release permits after consume.
6. Finish all splits, or transition the whole controller to failed/cancelled.

`ORDER BY` is not implemented by this contract; it remains an upper SQL operator.

## Retry and failure

- Retry only classified transient failures before the split's first batch is delivered.
- Bound attempts and apply the same Snapshot/context to every attempt.
- After any delivery, a later read failure fails the statement closed; never replay the
  whole split.
- Permanent, authorization, schema, Snapshot, contract-version and credential failures
  fail closed immediately.
- Cancellation stops new admissions, cancels readers/remote requests, releases all
  permits and returns a cancellation error; no partial success is reported.

## Resource ownership

Controller owns reader close, queue slots, memory tokens, remote request permits and
worker goroutines. Ownership transfer of a batch occurs exactly once at delivery.
Close is idempotent and safe on every state path.

## Compatibility

The contract is versioned and range-shaped. V1 emits only file ranges, but consumers
must preserve typed range and split ID without assuming a file-only representation.
Future row-group/byte ranges and distributed worker placement reuse Snapshot, retry,
cancellation, ordering and ownership semantics. Lake-disabled Native plans do not
instantiate this contract.
