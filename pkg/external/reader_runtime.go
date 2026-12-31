// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
)

type metadataRowCountReader struct {
	count  int64
	opened bool
}

func (r *metadataRowCountReader) Open(context.Context) error {
	r.opened = true
	return nil
}

func (r *metadataRowCountReader) Next(context.Context) (ExternalBatch, error) {
	if !r.opened {
		return ExternalBatch{}, errors.New("metadata row-count reader is not open")
	}
	return ExternalBatch{}, io.EOF
}

func (r *metadataRowCountReader) Close() error {
	r.opened = false
	return nil
}

func (r *metadataRowCountReader) MetadataRowCount() (int64, bool) { return r.count, true }

func appendUniqueFallback(reasons []FallbackReason, reason FallbackReason) []FallbackReason {
	for _, existing := range reasons {
		if existing == reason {
			return reasons
		}
	}
	return append(reasons, reason)
}

func pushdownDiagnosticFromNegotiated(request PushdownRequest, negotiated NegotiatedPushdown) externalscan.PushdownDiagnostic {
	requested := make([]string, 0, 4)
	accepted := make([]string, 0, 4)
	if len(request.Projection) > 0 {
		requested = append(requested, "projection")
	}
	if request.Filter != "" {
		requested = append(requested, "filter")
	}
	if request.Limit > 0 {
		requested = append(requested, "limit")
	}
	if request.RowCount {
		requested = append(requested, "row_count")
	}
	if request.JoinKeySet != nil {
		requested = append(requested, "join_key_collection")
	}
	if request.DynamicFilter != nil {
		requested = append(requested, "dynamic_filter")
	}
	if len(negotiated.AcceptedProjection) > 0 {
		accepted = append(accepted, "projection")
	}
	if negotiated.AcceptedFilter != "" {
		accepted = append(accepted, "filter")
	}
	if negotiated.LimitAccepted {
		accepted = append(accepted, "limit")
	}
	if negotiated.RowCountAccepted {
		accepted = append(accepted, "row_count")
	}
	if negotiated.JoinKeySetAccepted {
		accepted = append(accepted, "join_key_collection")
	}
	if negotiated.DynamicFilterAccepted {
		accepted = append(accepted, "dynamic_filter")
	}
	fallbacks := make(map[string]int64, len(negotiated.FallbackReasons))
	for _, reason := range negotiated.FallbackReasons {
		fallbacks[string(reason)]++
	}
	diagnostic := externalscan.PushdownDiagnostic{RequestedOperations: requested, AcceptedOperations: accepted, ResidualFilter: negotiated.ResidualFilter, Fallbacks: fallbacks}
	if negotiated.DynamicFilterDomain != nil {
		diagnostic.DynamicFilter = &externalscan.DynamicFilterDiagnostic{
			Representation:            string(negotiated.DynamicFilterDomain.Representation),
			CollectionMode:            string(negotiated.DynamicFilterDomain.CollectionMode),
			TransitionReason:          negotiated.DynamicFilterDomain.TransitionReason,
			SplitEnumerationAccepted:  negotiated.DynamicFilterSplitAccepted,
			RowGroupAccepted:          negotiated.DynamicFilterRowGroupAccepted,
			FallbackReason:            string(negotiated.FallbackReason),
			CollectionDistinctValues:  int64(len(negotiated.DynamicFilterDomain.Values)),
			CollectionSerializedBytes: int64(negotiated.DynamicFilterDomain.SerializedBytes),
			CollectionRangeCount:      int64(len(negotiated.DynamicFilterDomain.Ranges)),
			Completed:                 negotiated.DynamicFilterDomain.Representation != DynamicFilterUnknown,
		}
		if negotiated.DynamicFilterDomain.SnapshotContext != nil {
			diagnostic.DynamicFilter.SnapshotID = negotiated.DynamicFilterDomain.SnapshotContext.SnapshotID
		}
	}
	return diagnostic
}

// NewParallelReaderWithObjectContext uses the optional bounded split seam. It
// fails closed when a provider has not opted into split planning, preserving the
// existing pinned-reader path for connectors that are not yet parallel-aware.
func NewParallelReaderWithObjectContext(ctx context.Context, tableInfo *model.TableInfo, objectContext ExternalObjectContext, maxWorkers int, budget *externalscan.BudgetPair) (BatchReader, error) {
	if err := validateReaderRequest(tableInfo); err != nil {
		return nil, err
	}
	if err := objectContext.Validate(); err != nil {
		return nil, err
	}
	if err := authorizeExternalObjectContext(ctx, objectContext); err != nil {
		return nil, err
	}
	provider, err := resolveProvider(ctx, tableInfo)
	if err != nil {
		return nil, err
	}
	parallelProvider, ok := provider.(ParallelScanPlanProvider)
	if !ok {
		return nil, fmt.Errorf("%w: connector %s", ErrPinnedProviderNotSupported, tableInfo.ExternalConnector)
	}
	snapshot, splits, factory, err := parallelProvider.PlanParallelScan(ctx, objectContext)
	if err != nil {
		return nil, err
	}
	if budget == nil {
		budget = externalscan.DefaultRuntime().NewQueryBudget()
	}
	return newParallelBatchReader(snapshot, splits, factory, maxWorkers, budget), nil
}

type parallelBatchReader struct {
	snapshot   externalscan.PinnedSnapshotContext
	splits     []externalscan.ScanSplit
	factory    externalscan.SplitReaderFactory
	maxWorkers int
	budget     *externalscan.BudgetPair
	results    chan ExternalBatch
	done       chan struct{}
	cancel     context.CancelFunc
	err        error
	opened     bool
	delivered  bool
	diagnostic *externalscan.DiagnosticRecorder
}

func newParallelBatchReader(snapshot externalscan.PinnedSnapshotContext, splits []externalscan.ScanSplit, factory externalscan.SplitReaderFactory, maxWorkers int, budget *externalscan.BudgetPair) *parallelBatchReader {
	diagnostic := externalscan.NewDiagnosticRecorder(snapshot.SourceIdentity, snapshot.SnapshotID)
	return &parallelBatchReader{snapshot: snapshot, splits: splits, factory: factory, maxWorkers: maxWorkers, budget: budget, diagnostic: diagnostic}
}

func (r *parallelBatchReader) Open(ctx context.Context) error {
	if r.opened {
		return errors.New("parallel external reader is already open")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r.maxWorkers <= 0 {
		return errors.New("parallel external reader max workers must be positive")
	}
	r.results = make(chan ExternalBatch, 1)
	r.done = make(chan struct{})
	r.delivered = false
	// The controller lifetime is owned by the reader. Query cancellation is
	// observed by Next (and cancels the controller there) so a context that is
	// released immediately after the final batch cannot race the controller's
	// terminal success transition.
	runCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	if err := ctx.Err(); err != nil {
		r.cancel()
	}
	consumer := parallelBatchConsumer{results: r.results}
	controller, err := externalscan.NewParallelController(externalscan.ControllerConfig{
		Snapshot: r.snapshot, Splits: r.splits, Budget: r.budget, Factory: r.factory, Consumer: consumer, Diagnostic: r.diagnostic,
	}, r.maxWorkers)
	if err != nil {
		r.cancel()
		return err
	}
	r.opened = true
	go func() {
		r.err = controller.Run(runCtx)
		close(r.results)
		close(r.done)
	}()
	return nil
}

type parallelBatchConsumer struct{ results chan<- ExternalBatch }

func (c parallelBatchConsumer) Consume(ctx context.Context, batch externalscan.ExternalBatch) error {
	rows, rowsOK := batch.Rows.([][]types.Datum)
	columnar, columnarOK := batch.Rows.(*ColumnarBatch)
	if !rowsOK && !columnarOK {
		return fmt.Errorf("parallel external batch has unsupported rows type %T", batch.Rows)
	}
	select {
	case c.results <- ExternalBatch{SplitID: batch.SplitID, SnapshotID: batch.SnapshotID, Rows: rows, Columnar: columnar, Bytes: batch.Bytes}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *parallelBatchReader) Next(ctx context.Context) (ExternalBatch, error) {
	if !r.opened {
		return ExternalBatch{}, errors.New("parallel external reader is not open")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		select {
		case <-r.done:
			if r.err != nil {
				return ExternalBatch{}, r.err
			}
			return ExternalBatch{}, io.EOF
		default:
			r.cancel()
			return ExternalBatch{}, err
		}
	}
	select {
	case batch, ok := <-r.results:
		if ok {
			r.delivered = true
			return batch, nil
		}
		if r.err != nil {
			return ExternalBatch{}, r.err
		}
		return ExternalBatch{}, io.EOF
	case <-ctx.Done():
		// A query context may be released at the same time the controller
		// publishes its terminal EOF. Prefer the terminal result when the
		// controller is already done; otherwise propagate cancellation.
		select {
		case <-r.done:
			if r.err != nil {
				return ExternalBatch{}, r.err
			}
			return ExternalBatch{}, io.EOF
		default:
		}
		if r.delivered {
			timer := time.NewTimer(100 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-r.done:
				if r.err != nil {
					return ExternalBatch{}, r.err
				}
				return ExternalBatch{}, io.EOF
			case <-timer.C:
			}
		}
		r.cancel()
		return ExternalBatch{}, ctx.Err()
	}
}

func (r *parallelBatchReader) Close() error {
	if !r.opened {
		return nil
	}
	r.cancel()
	<-r.done
	r.opened = false
	// Close is also used by upper SQL operators when they intentionally stop
	// early (for example, LIMIT has produced enough rows). The controller's
	// context.Canceled in that path is expected cleanup, not a statement error;
	// real source/controller failures remain fail-closed and are returned.
	if errors.Is(r.err, context.Canceled) || errors.Is(r.err, externalscan.ErrCancelled) {
		return nil
	}
	return r.err
}

func (r *parallelBatchReader) ScanDiagnostic() externalscan.ScanDiagnostic {
	return r.diagnostic.Snapshot()
}

// ScanMetrics adapts controller diagnostics to the executor's common metrics
// surface. Parallel readers do not have a connector-specific file metrics
// provider, but their redacted diagnostic counters are authoritative for the
// selected/read split counts and row/byte totals.
func (r *parallelBatchReader) ScanMetrics() ScanMetrics {
	diagnostic := r.diagnostic.Snapshot()
	snapshotID, _ := strconv.ParseInt(diagnostic.SnapshotID, 10, 64)
	return ScanMetrics{
		SnapshotID:                 snapshotID,
		SelectedFiles:              diagnostic.SelectedFiles,
		PrunedFiles:                diagnostic.PrunedFiles,
		ReadFiles:                  diagnostic.ReadFiles,
		SelectedRowGroups:          diagnostic.SelectedRowGroups,
		PrunedRowGroups:            diagnostic.PrunedRowGroups,
		RetainedUncertainRowGroups: diagnostic.RetainedUncertainRowGroups,
		SelectedPages:              diagnostic.SelectedPages,
		PrunedPages:                diagnostic.PrunedPages,
		RetainedUncertainPages:     diagnostic.RetainedUncertainPages,
		Rows:                       diagnostic.Rows,
		Bytes:                      diagnostic.Bytes,
	}
}

var _ BatchReader = (*parallelBatchReader)(nil)

func validateReaderRequest(tableInfo *model.TableInfo) error {
	if !LakeCapabilityEnabled() {
		return ErrCapabilityDisabled
	}
	if tableInfo == nil {
		return errors.New("external table metadata is nil")
	}
	return nil
}

func resolveProvider(ctx context.Context, tableInfo *model.TableInfo) (TableProvider, error) {
	if scope, ok := ExternalSessionScopeFromContext(ctx); ok {
		if provider, found := scope.Provider(tableInfo.ID); found {
			return provider, nil
		}
		if factory, found := scope.Connector(tableInfo.ExternalConnector); found {
			provider, err := factory(ctx, tableInfo)
			if err != nil {
				return nil, err
			}
			if provider == nil {
				return nil, fmt.Errorf("%w: scoped connector factory %s returned nil provider", ErrProviderNotRegistered, tableInfo.ExternalConnector)
			}
			return provider, nil
		}
	}
	if provider, ok := DefaultExternalRuntime().Provider(tableInfo.ID); ok {
		return provider, nil
	}
	if factory, ok := DefaultExternalRuntime().Connector(tableInfo.ExternalConnector); ok {
		provider, err := factory(ctx, tableInfo)
		if err != nil {
			return nil, err
		}
		if provider != nil {
			return provider, nil
		}
	}
	value, ok := providers.Load(tableInfo.ID)
	if ok {
		provider, valid := value.(TableProvider)
		if !valid || provider == nil {
			return nil, fmt.Errorf("%w: table ID %d has invalid provider", ErrProviderNotRegistered, tableInfo.ID)
		}
		return provider, nil
	}
	factoryValue, ok := connectorFactories.Load(strings.ToLower(tableInfo.ExternalConnector))
	if !ok {
		return nil, fmt.Errorf("%w: table ID %d", ErrProviderNotRegistered, tableInfo.ID)
	}
	factory, ok := factoryValue.(ConnectorFactory)
	if !ok {
		return nil, fmt.Errorf("%w: connector factory %s has invalid type", ErrProviderNotRegistered, tableInfo.ExternalConnector)
	}
	provider, err := factory(ctx, tableInfo)
	if err != nil {
		return nil, err
	}
	if provider == nil {
		return nil, fmt.Errorf("%w: connector factory %s returned nil provider", ErrProviderNotRegistered, tableInfo.ExternalConnector)
	}
	return provider, nil
}

// ValidateReader checks the lightweight statement-start prerequisites without
// creating a provider or opening any external files. The executor uses this to
// preserve early capability/provider errors while deferring source I/O.
func ValidateReader(tableInfo *model.TableInfo) error {
	if !LakeCapabilityEnabled() {
		return ErrCapabilityDisabled
	}
	if tableInfo == nil {
		return errors.New("external table metadata is nil")
	}
	if _, ok := providers.Load(tableInfo.ID); ok {
		return nil
	}
	if _, ok := connectorFactories.Load(strings.ToLower(tableInfo.ExternalConnector)); !ok {
		return fmt.Errorf("%w: table ID %d", ErrProviderNotRegistered, tableInfo.ID)
	}
	return nil
}

// MockProvider is a deterministic provider for SQL integration tests.
type MockProvider struct {
	Batches       []ExternalBatch
	SchemaColumns []*model.ColumnInfo
	PushedDown    string
	Residual      string
	Metrics       ScanMetrics
}

// NewReader implements TableProvider.
func (p MockProvider) NewReader(context.Context, *model.TableInfo) (BatchReader, error) {
	// Copy the batch slice so appending to the fixture after statement start
	// cannot change which batches an in-flight query observes. Columnar batches
	// are owned and released by the reader, so clone their buffers as well;
	// otherwise a second statement against the deterministic mock would see a
	// batch released by the first statement.
	batches := append([]ExternalBatch(nil), p.Batches...)
	for i := range batches {
		if batches[i].Columnar == nil {
			continue
		}
		original := batches[i].Columnar
		clone := &ColumnarBatch{
			RowCount: original.RowCount, Bytes: original.Bytes,
			SnapshotID: original.SnapshotID, SchemaFingerprint: original.SchemaFingerprint,
			Projection: append([]int(nil), original.Projection...),
			Selection:  append([]int(nil), original.Selection...),
		}
		clone.Columns = make([][]types.Datum, len(original.Columns))
		for column, values := range original.Columns {
			clone.Columns[column] = append([]types.Datum(nil), values...)
		}
		clone.TypedColumns = make([]ColumnVector, len(original.TypedColumns))
		for column, vector := range original.TypedColumns {
			clone.TypedColumns[column] = cloneColumnVector(vector)
		}
		batches[i].Columnar = clone
	}
	metrics := p.Metrics
	metrics.PushedDown = p.PushedDown
	metrics.Residual = p.Residual
	return &mockBatchReader{batches: batches, metrics: metrics}, nil
}

func cloneColumnVector(original ColumnVector) ColumnVector {
	clone := original
	clone.Validity = append([]bool(nil), original.Validity...)
	clone.DictionaryCodes = append([]int32(nil), original.DictionaryCodes...)
	clone.Dictionary = append([]types.Datum(nil), original.Dictionary...)
	switch values := original.Values.(type) {
	case []bool:
		clone.Values = append([]bool(nil), values...)
	case []int64:
		clone.Values = append([]int64(nil), values...)
	case []uint64:
		clone.Values = append([]uint64(nil), values...)
	case []float32:
		clone.Values = append([]float32(nil), values...)
	case []float64:
		clone.Values = append([]float64(nil), values...)
	case []string:
		clone.Values = append([]string(nil), values...)
	case [][]byte:
		bytes := make([][]byte, len(values))
		for i := range values {
			bytes[i] = append([]byte(nil), values[i]...)
		}
		clone.Values = bytes
	case []types.Datum:
		clone.Values = append([]types.Datum(nil), values...)
	}
	return clone
}

// Schema implements SchemaProvider for registration tests.
func (p MockProvider) Schema(context.Context, ExternalIdentity) ([]*model.ColumnInfo, error) {
	return p.SchemaColumns, nil
}

func (p MockProvider) ScanPlan() ScanMetrics {
	metrics := p.Metrics
	metrics.PushedDown = p.PushedDown
	metrics.Residual = p.Residual
	return metrics
}

type mockBatchReader struct {
	batches []ExternalBatch
	idx     int
	opened  bool
	metrics ScanMetrics
}

func (r *mockBatchReader) ScanMetrics() ScanMetrics { return r.metrics }

func (r *mockBatchReader) Open(context.Context) error {
	r.idx = 0
	r.opened = true
	return nil
}

func (r *mockBatchReader) Next(ctx context.Context) (ExternalBatch, error) {
	if err := ctx.Err(); err != nil {
		return ExternalBatch{}, err
	}
	if !r.opened {
		return ExternalBatch{}, errors.New("external batch reader is not open")
	}
	if r.idx >= len(r.batches) {
		return ExternalBatch{}, io.EOF
	}
	b := r.batches[r.idx]
	r.idx++
	return b, nil
}

func (r *mockBatchReader) Close() error {
	r.opened = false
	return nil
}
