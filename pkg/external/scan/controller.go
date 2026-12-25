package scan

import "context"

// SplitReader owns one validated ScanSplit. It must not reload Catalog metadata
// or substitute a newer Snapshot while reading.
type SplitReader interface {
	Open(context.Context, ScanSplit) error
	Next(context.Context) (ExternalBatch, error)
	Close() error
}

// SplitReaderFactory creates a reader for one split. The controller owns the
// resulting reader lifecycle and closes it on every terminal path.
type SplitReaderFactory interface {
	NewSplitReader(context.Context, ScanSplit) (SplitReader, error)
}

// BatchConsumer receives completion-order batches. It must release ownership
// or return an error; the controller never promises global ordering.
type BatchConsumer interface {
	Consume(context.Context, ExternalBatch) error
}

// ControllerConfig contains immutable inputs for a query-local controller.
type ControllerConfig struct {
	Snapshot PinnedSnapshotContext
	Splits   []ScanSplit
	Budget   *BudgetPair
	Factory  SplitReaderFactory
	Consumer BatchConsumer
}
