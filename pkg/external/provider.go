package external

import (
	"context"
	"errors"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// BatchReader reads one external scan. Implementations must return io.EOF only
// after all rows have been delivered and must honor context cancellation.
type BatchReader interface {
	Open(context.Context) error
	Next(context.Context) (ExternalBatch, error)
	Close() error
}

// TableProvider resolves one External Table and creates its scan reader.
type TableProvider interface {
	NewReader(context.Context, *model.TableInfo) (BatchReader, error)
}

type PinnedTableProvider interface {
	NewReaderWithContext(context.Context, ExternalObjectContext) (BatchReader, error)
}

var ErrPushdownProviderNotSupported = errors.New("external provider does not support filter pushdown")

type CapabilityProvider interface {
	Capabilities(context.Context, ExternalObjectContext) (CapabilitySet, error)
}

type PushdownTableProvider interface {
	NewReaderWithPushdown(context.Context, ExternalObjectContext, NegotiatedPushdown) (BatchReader, error)
}

type RowCountProvider interface {
	RowCount(context.Context, ExternalObjectContext) (count int64, exact bool, err error)
}

// PlannerStatsProvider exposes validated, source-neutral planning facts for a
// pinned external object. Concrete connectors may implement this without
// leaking connector types into generic planner code.
type PlannerStatsProvider interface {
	PlannerStats(context.Context, ExternalObjectContext) (ExternalPlannerStats, error)
}

type MetadataRowCountReader interface {
	MetadataRowCount() (count int64, exact bool)
}

type ParallelPushdownScanPlanProvider interface {
	PlanParallelScanWithPushdown(context.Context, ExternalObjectContext, NegotiatedPushdown) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error)
}

type ScanSplit = externalscan.ScanSplit
type ScanSplitReader = externalscan.SplitReader
type ScanSplitReaderFactory = externalscan.SplitReaderFactory

type ScanDiagnosticProvider interface {
	ScanDiagnostic() externalscan.ScanDiagnostic
}

type ParallelScanPlanProvider interface {
	PlanParallelScan(context.Context, ExternalObjectContext) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error)
}
