// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor

import (
	"context"
	stderrors "errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/memory"
)

// ExternalTableReaderExec reads batches from the process-local External Source
// seam. It is deliberately small: planning and source-specific behavior stay
// behind external.TableProvider.
type ExternalTableReaderExec struct {
	exec.BaseExecutorV2
	vars                 *variable.SessionVars
	tableInfo            *model.TableInfo
	objectContext        *external.ExternalObjectContext
	pushdownFilter       string
	residualConditions   expression.CNFExprs
	evalContext          expression.EvalContext
	negotiatedPushdown   *external.NegotiatedPushdown
	requestedProjection  []int
	acceptedProjection   []int
	batchProjection      []int // physical source offsets of the current payload
	authorization        *external.CatalogAuthorizationBinding
	runtimeScope         *external.ExternalSessionScope
	statementScope       *external.ExternalStatementScope
	diagnosticSink       *external.DiagnosticSink
	reader               external.BatchReader
	rows                 [][]types.Datum
	rowIdx               int
	columnar             *external.ColumnarBatch
	columnarRowIdx       int
	eof                  bool
	columnOffsets        []int
	metrics              external.ScanMetrics
	diagnostic           external.ScanDiagnostic
	diagnosticSet        bool
	scanStats            *execdetails.BasicRuntimeStats
	scanPlanID           int
	runtimeColl          *execdetails.RuntimeStatsColl
	runtime              *externalScanRuntimeRecorder
	runtimeGroup         *externalTaskRuntimeStats
	firstBatchAt         time.Time
	firstBatchSet        bool
	terminalError        error
	columnarSumColumn    int
	columnarSumEnabled   bool
	columnarCountEnabled bool
	metadataCountEnabled bool
	columnarSumDone      bool
	columnarSumSeen      bool
	columnarSumValue     int64
	externalLimit        int64
	joinKeyColumnIndex   int
	joinKeyValues        []int64
	joinKeyRangeSet      bool
	joinKeyRangeMin      int64
	joinKeyRangeMax      int64
	joinKeyRangeRows     int
}

var _ exec.Executor = (*ExternalTableReaderExec)(nil)

func newExternalTableReaderExec(
	vars *variable.SessionVars,
	schema *expression.Schema,
	id int,
	tableInfo *model.TableInfo,
	columns []*expression.Column,
	scanPlanID int,
) *ExternalTableReaderExec {
	columnOffsets := make([]int, len(columns))
	for i, column := range columns {
		columnOffsets[i] = sourceOffsetForColumn(tableInfo, column)
	}
	reader := &ExternalTableReaderExec{
		BaseExecutorV2: exec.NewBaseExecutorV2(vars, schema, id),
		vars:           vars,
		tableInfo:      tableInfo,
		columnOffsets:  columnOffsets,
		scanPlanID:     scanPlanID,
		runtimeColl:    vars.StmtCtx.RuntimeStatsColl,
		runtime:        &externalScanRuntimeRecorder{},
		diagnosticSink: external.NewDiagnosticSink(),
	}
	if vars.StmtCtx.RuntimeStatsColl != nil && scanPlanID > 0 {
		reader.scanStats = vars.StmtCtx.RuntimeStatsColl.GetBasicRuntimeStats(scanPlanID)
	}
	return reader
}

// sourceOffsetForColumn returns the stable source offset for a planner column.
// Column.Index is deliberately not used here: after column pruning it is the
// compact child-chunk index, while the external reader negotiates projection
// using the source table's offsets. Column IDs survive pruning and are shared
// by the scan schema, parent expressions, and table metadata.
func sourceOffsetForColumn(tableInfo *model.TableInfo, column *expression.Column) int {
	if column == nil || column.ID == model.ExtraHandleID {
		return -1
	}
	if tableInfo != nil {
		for _, info := range tableInfo.Columns {
			if info.ID == column.ID {
				return info.Offset
			}
		}
	}
	// Legacy/mock plans may not carry table metadata. Preserve their existing
	// behavior as a safe fallback.
	return column.Index
}

func newExternalTableReaderExecFromPlan(
	vars *variable.SessionVars,
	schema *expression.Schema,
	id int,
	tableInfo *model.TableInfo,
	columns []*expression.Column,
	scanPlanID int,
	objectContext *external.ExternalObjectContext,
	authorization ...external.CatalogAuthorizationBinding,
) (*ExternalTableReaderExec, error) {
	reader := newExternalTableReaderExec(vars, schema, id, tableInfo, columns, scanPlanID)
	if len(authorization) > 0 {
		binding := authorization[0]
		reader.authorization = &binding
	}
	if objectContext != nil {
		if err := reader.SetObjectContext(*objectContext); err != nil {
			return nil, err
		}
	}
	return reader, nil
}

// SetPushdownFilter installs a source-side optimization request. The same
// predicate remains in TiDB's normal selection path as residual work.
func (e *ExternalTableReaderExec) SetExternalRuntimeScope(scope *external.ExternalSessionScope) {
	e.runtimeScope = scope
}

func (e *ExternalTableReaderExec) SetPushdownFilter(filter string) {
	e.pushdownFilter = filter
}

// SetJoinKeyCollection installs a bounded integer key request before the
// reader opens. HashJoin calls this after its build phase and before probing.
func (e *ExternalTableReaderExec) SetJoinKeyCollection(columnIndex int, values []int64) error {
	if columnIndex < 0 || columnIndex >= len(e.columnOffsets) || len(values) == 0 {
		return nil
	}
	e.joinKeyColumnIndex = columnIndex
	e.joinKeyValues = append(e.joinKeyValues[:0], values...)
	e.joinKeyRangeSet = false
	return nil
}

// SetJoinKeyRange installs the Trino-style bounded min/max fallback after the
// exact key collector crosses its count/size budget. It remains a candidate
// filter; the exact Join predicate is still evaluated by the parent executor.
func (e *ExternalTableReaderExec) SetJoinKeyRange(columnIndex int, minValue, maxValue int64, rows int) error {
	if columnIndex < 0 || columnIndex >= len(e.columnOffsets) || minValue > maxValue || rows <= 0 {
		return nil
	}
	e.joinKeyColumnIndex = columnIndex
	e.joinKeyValues = nil
	e.joinKeyRangeSet = true
	e.joinKeyRangeMin = minValue
	e.joinKeyRangeMax = maxValue
	e.joinKeyRangeRows = rows
	return nil
}

// SetExternalLimit records a source LIMIT propagated by a direct parent
// PhysicalLimit. The value includes OFFSET+COUNT; the SQL Limit executor still
// applies the exact offset/count semantics after the source stops early.
func (e *ExternalTableReaderExec) SetExternalLimit(offset, count uint64) bool {
	const maxInt64 = uint64(^uint64(0) >> 1)
	if count == 0 || offset > maxInt64 || count > maxInt64-offset {
		return false
	}
	limit := int64(offset + count)
	if e.externalLimit == 0 || limit < e.externalLimit {
		e.externalLimit = limit
	}
	return true
}

// SetResidualConditions installs the complete TiDB predicate list. Source
// pushdown is only an optimization; these conditions remain authoritative.
func (e *ExternalTableReaderExec) SetResidualConditions(conditions []expression.Expression) {
	e.residualConditions = append(e.residualConditions[:0], conditions...)
}

// CanSkipSelection reports whether this reader already evaluates the exact
// predicates carried by an upper Selection executor. External scans retain
// every table predicate as residualConditions and evaluate it before rows
// leave the reader (columnar VecEvalBool when possible, row fallback
// otherwise), so running a second Selection would only repeat the work.
func (e *ExternalTableReaderExec) CanSkipSelection(filters []expression.Expression) bool {
	if e.evalContext == nil || len(filters) != len(e.residualConditions) {
		return false
	}
	for i, filter := range filters {
		if !e.residualConditions[i].Equal(e.evalContext, filter) {
			return false
		}
	}
	return len(filters) > 0
}

// SetEvalContext supplies the statement evaluation context for residual SQL
// semantics (including NULL and collation behavior).
func (e *ExternalTableReaderExec) SetEvalContext(evalContext expression.EvalContext) {
	e.evalContext = evalContext
}

// SetColumnarSumColumn enables the narrow global SUM fast path. The parent
// HashAgg still owns SQL finalization; this reader only emits one partial sum
// row after scanning the columnar batches. Unsupported types are rejected by
// the planner and continue through the normal row path.
func (e *ExternalTableReaderExec) SetColumnarSumColumn(column int) {
	e.columnarSumColumn = column
	e.columnarSumEnabled = column >= 0
}

func (e *ExternalTableReaderExec) EnableColumnarSum(column int) bool {
	if column < 0 {
		return false
	}
	for _, source := range e.columnOffsets {
		if source == column {
			e.SetColumnarSumColumn(column)
			return true
		}
	}
	return false
}

func (e *ExternalTableReaderExec) EnableColumnarCount() bool {
	// A connector may only prune files. Counting its raw rows would skip
	// the SQL predicate, notably on the row-oriented fallback path.
	if len(e.columnOffsets) == 0 || len(e.residualConditions) != 0 || e.pushdownFilter != "" {
		return false
	}
	e.columnarCountEnabled = true
	e.columnarSumEnabled = true
	return true
}

// EnableMetadataCount asks a pinned external connector to answer a pure
// COUNT(*) from exact snapshot metadata.  The connector negotiates this
// independently and returns false-to-scan when metadata cannot prove the
// result (filters, deletes, or unsupported formats).
func (e *ExternalTableReaderExec) EnableMetadataCount() bool {
	if !e.EnableColumnarCount() {
		return false
	}
	e.metadataCountEnabled = true
	return true
}

// SetObjectContext installs the immutable Catalog-native context selected at
// statement planning. A context must be set before opening this executor; when
// absent, legacy External Table execution retains its existing provider path.
func (e *ExternalTableReaderExec) SetObjectContext(objectContext external.ExternalObjectContext) error {
	if err := objectContext.Validate(); err != nil {
		return err
	}
	copy := objectContext
	e.objectContext = &copy
	return nil
}

// Open resolves the provider once for the statement.
func (e *ExternalTableReaderExec) Open(ctx context.Context) error {
	if err := e.Close(); err != nil {
		return err
	}
	if err := external.ValidateReader(e.tableInfo); err != nil {
		return err
	}
	e.rows = e.rows[:0]
	e.rowIdx = 0
	e.columnar = nil
	e.columnarRowIdx = 0
	e.eof = false
	e.acceptedProjection = nil
	e.requestedProjection = nil
	e.metrics = external.ScanMetrics{}
	e.terminalError = nil
	e.columnarSumDone = false
	e.columnarSumSeen = false
	e.columnarSumValue = 0
	e.diagnostic = external.ScanDiagnostic{}
	e.diagnosticSet = false
	if e.objectContext != nil {
		e.metrics.CatalogName = e.objectContext.CatalogName
		e.metrics.SchemaID = e.objectContext.SchemaID
		e.metrics.SchemaFingerprint = e.objectContext.SchemaFingerprint
		e.metrics.RefreshStatus = "pinned"
	}
	e.runtime.Reset()
	e.runtimeGroup = nil
	e.firstBatchAt = time.Time{}
	e.firstBatchSet = false
	external.ResetScanMetrics(e.tableInfo.ID)
	return nil
}

func (e *ExternalTableReaderExec) openReader(ctx context.Context) error {
	if e.reader != nil {
		return nil
	}
	ctx = external.WithScanRuntimeRecorder(ctx, e.runtime)
	if e.runtimeScope != nil {
		e.statementScope = e.runtimeScope.NewStatementScope(ctx)
		if err := e.statementScope.Err(); err != nil {
			return err
		}
		ctx = e.statementScope.Context()
		ctx = external.WithExternalSessionScope(ctx, e.runtimeScope)
	}
	var reader external.BatchReader
	var err error
	if e.objectContext != nil {
		if e.authorization != nil && e.authorization.Authorizer != nil {
			principal := ""
			if e.authorization.Principal != nil {
				principal = e.authorization.Principal()
			}
			ctx = external.WithCatalogAuthorization(ctx, principal, e.authorization.Authorizer())
		}
		queryBudget := external.NewQueryBudget(externalscan.Limits{
			Readers: e.vars.ExternalScanMaxReaders, QueuedBatches: e.vars.ExternalScanMaxQueuedBatches,
			Bytes: e.vars.ExternalScanMaxBytes, RemoteRequests: e.vars.ExternalScanMaxRemoteRequests,
		})
		pinnedSnapshot := external.PinnedSnapshotContextForObject(*e.objectContext)
		e.requestedProjection = e.sourceProjection()
		request := external.PushdownRequest{
			Projection:      e.requestedProjection,
			Filter:          e.pushdownFilter,
			SnapshotContext: &pinnedSnapshot,
		}
		// A residual may have no pushdown text. Neither a raw row limit nor
		// a metadata count may bypass TiDB's evaluation of that expression.
		if len(e.residualConditions) == 0 {
			request.Limit = e.externalLimit
			request.RowCount = e.metadataCountEnabled
		}
		if len(e.joinKeyValues) > 0 && e.objectContext != nil {
			sourceOffset := e.columnOffsets[e.joinKeyColumnIndex]
			if sourceOffset >= 0 && sourceOffset < len(e.objectContext.SchemaColumns) {
				keySet := external.NewJoinKeySet(e.joinKeyValues, 0, &pinnedSnapshot)
				request.JoinKeySet = &keySet
				request.JoinKeyColumn = e.objectContext.SchemaColumns[sourceOffset]
			}
		}
		if e.joinKeyRangeSet && e.objectContext != nil {
			sourceOffset := e.columnOffsets[e.joinKeyColumnIndex]
			if sourceOffset >= 0 && sourceOffset < len(e.objectContext.SchemaColumns) {
				domain := external.DynamicFilterDomain{
					Representation:  external.DynamicFilterRange,
					Column:          e.objectContext.SchemaColumns[sourceOffset],
					Ranges:          []external.DynamicFilterInterval{{Min: e.joinKeyRangeMin, Max: e.joinKeyRangeMax}},
					SerializedBytes: 16,
					CollectionMode:  external.DynamicFilterPrePartitioned,
					SnapshotContext: &pinnedSnapshot,
				}
				request.DynamicFilter = &domain
			}
		}
		ctx = externalscan.WithBudget(ctx, queryBudget)
		var negotiated external.NegotiatedPushdown
		reader, negotiated, err = external.NewReaderWithPushdown(ctx, e.tableInfo, *e.objectContext, request)
		if err == nil {
			e.negotiatedPushdown = &negotiated
			e.acceptedProjection = append(e.acceptedProjection[:0], negotiated.AcceptedProjection...)
			e.metrics.PushedDown = negotiated.AcceptedFilter
			if negotiated.JoinKeySetAccepted {
				if e.metrics.PushedDown == "" {
					e.metrics.PushedDown = "join_key_collection"
				} else {
					e.metrics.PushedDown += ",join_key_collection"
				}
			}
			if negotiated.DynamicFilterAccepted {
				if e.metrics.PushedDown == "" {
					e.metrics.PushedDown = "dynamic_filter"
				} else {
					e.metrics.PushedDown += ",dynamic_filter"
				}
			}
			e.metrics.Residual = negotiated.ResidualFilter
		} else if stderrors.Is(err, external.ErrPushdownProviderNotSupported) {
			reader, err = external.NewParallelReaderWithObjectContext(ctx, e.tableInfo, *e.objectContext, 1, queryBudget)
			if stderrors.Is(err, external.ErrPinnedProviderNotSupported) {
				reader, err = external.NewReaderWithObjectContext(ctx, e.tableInfo, *e.objectContext)
			}
		}
	} else {
		reader, err = external.NewReader(ctx, e.tableInfo)
	}
	if err != nil {
		return err
	}
	e.reader = reader
	if err := e.reader.Open(ctx); err != nil {
		_ = e.reader.Close()
		e.reader = nil
		return err
	}
	return nil
}

// nextSourceBatch binds the actual input layout before residual evaluation.
// A requested subset is not a physical layout: a row-only provider can send
// the full source row. A batch-local projection must not leak into a later batch.
func (e *ExternalTableReaderExec) nextSourceBatch(ctx context.Context) (external.ExternalBatch, error) {
	batch, err := e.reader.Next(ctx)
	if err != nil {
		return batch, err
	}
	if err := e.bindBatchProjection(&batch); err != nil {
		batch.Release()
		return external.ExternalBatch{}, err
	}
	return batch, nil
}

func (e *ExternalTableReaderExec) bindBatchProjection(batch *external.ExternalBatch) error {
	e.batchProjection = e.acceptedProjection
	var width int
	if b := batch.Columnar; b != nil {
		if err := b.Validate(); err != nil {
			return err
		}
		if len(b.Columns) != 0 && len(b.TypedColumns) != 0 {
			return errors.Wrap(external.ErrInvalidColumnarBatch, "ambiguous column payload")
		}
		if b.RowCount == 0 {
			return nil
		}
		width = len(b.Columns) + len(b.TypedColumns)
		if len(b.Projection) != 0 {
			if len(e.acceptedProjection) != 0 && !slices.Equal(e.acceptedProjection, b.Projection) {
				return errors.Wrap(external.ErrInvalidColumnarBatch, "batch projection differs from negotiated projection")
			}
			e.batchProjection = b.Projection
		}
	} else {
		if len(batch.Rows) == 0 {
			return nil
		}
		width = len(batch.Rows[0])
		for _, row := range batch.Rows {
			if len(row) != width {
				return errors.Wrap(external.ErrInvalidColumnarBatch, "inconsistent row width")
			}
		}
	}
	projection := e.batchProjection
	if len(projection) != 0 {
		if len(projection) != width {
			return errors.Wrap(external.ErrInvalidColumnarBatch, "projection width mismatch")
		}
		seen := make(map[int]struct{}, width)
		for _, source := range projection {
			_, duplicate := seen[source]
			if duplicate || source < 0 || (e.tableInfo != nil && len(e.tableInfo.Columns) > 0 && source >= len(e.tableInfo.Columns)) {
				return errors.Wrap(external.ErrInvalidColumnarBatch, "invalid source projection")
			}
			seen[source] = struct{}{}
		}
	}
	if e.requestedProjection == nil {
		e.requestedProjection = e.sourceProjection()
	}
	for _, source := range e.requestedProjection {
		if pos := e.batchPosition(source); pos < 0 || pos >= width {
			return errors.Wrapf(external.ErrInvalidColumnarBatch, "projection missing source column %d", source)
		}
	}
	return nil
}

func (e *ExternalTableReaderExec) batchPosition(source int) int {
	if len(e.batchProjection) != 0 {
		return slices.Index(e.batchProjection, source)
	}
	if len(e.acceptedProjection) != 0 {
		return slices.Index(e.acceptedProjection, source)
	}
	return source
}

// Next returns one chunk of External Source rows.
func (e *ExternalTableReaderExec) Next(ctx context.Context, req *chunk.Chunk) (retErr error) {
	start := time.Now()
	if !e.firstBatchSet {
		e.firstBatchAt = start
	}
	ctx = external.WithScanRuntimeRecorder(ctx, e.runtime)
	defer func() {
		// A reader error invalidates the whole statement. Do not expose rows
		// fetched before that error, and do not publish them as a successful
		// scan in the fail-closed metrics surface.
		if retErr != nil {
			req.Reset()
			e.metrics.Rows = 0
			e.metrics.Bytes = 0
			e.publishMetrics()
		}
		if e.scanStats != nil {
			e.scanStats.Record(time.Since(start), req.NumRows())
		}
	}()
	if err := ctx.Err(); err != nil {
		e.terminalError = err
		_ = e.Close()
		return err
	}
	req.GrowAndReset(e.MaxChunkSize())
	if e.columnarSumEnabled {
		return e.nextColumnarSum(ctx, req)
	}
	// Once the previous call consumed the reader's terminal EOF, the executor
	// is drained. Do not reopen a new reader merely to produce the required
	// empty chunk: doing so can start a fresh controller and make Close observe
	// a cancellation instead of the already-successful scan terminal state.
	if e.eof {
		e.publishMetrics()
		e.publishRuntimeStats()
		return nil
	}
	if err := e.openReader(ctx); err != nil {
		e.terminalError = err
		return err
	}
	requiredRows := req.RequiredRows()
	if requiredRows <= 0 || requiredRows > e.MaxChunkSize() {
		requiredRows = e.MaxChunkSize()
	}
	for req.NumRows() < requiredRows {
		for e.columnar != nil && e.columnarRowIdx < e.columnar.RowCount && req.NumRows() < requiredRows {
			if err := e.appendColumnarRow(req, e.columnar, e.columnarRowIdx); err != nil {
				e.terminalError = err
				return err
			}
			e.columnarRowIdx++
		}
		if e.columnar != nil && e.columnarRowIdx >= e.columnar.RowCount {
			e.columnar.Release()
			e.columnar = nil
			e.columnarRowIdx = 0
		}
		for e.rowIdx < len(e.rows) && req.NumRows() < requiredRows {
			row, err := e.projectRow(e.rows[e.rowIdx])
			if err != nil {
				e.terminalError = err
				return err
			}
			// Append through the destination schema. An untyped NULL in a
			// MutRow has no fixed-width slot and would shift subsequent values.
			req.SetNumVirtualRows(req.GetNumVirtualRows() + 1)
			for i := range row {
				req.AppendDatum(i, &row[i])
				e.metrics.Bytes += row[i].EstimatedMemUsage()
			}
			e.metrics.Rows++
			e.rowIdx++
		}
		if req.NumRows() >= requiredRows || e.eof {
			break
		}
		batch, err := e.nextSourceBatch(ctx)
		if err == io.EOF {
			e.eof = true
			e.publishMetrics()
			closeStarted := time.Now()
			closeErr := e.reader.Close()
			e.runtime.RecordPhase(external.ScanPhaseClose, time.Since(closeStarted))
			e.publishRuntimeStats()
			if closeErr != nil {
				e.terminalError = closeErr
				return closeErr
			}
			e.reader = nil
			break
		}
		if err != nil {
			e.terminalError = err
			_ = e.Close()
			return err
		}
		if batch.Columnar != nil && len(e.residualConditions) == 0 {
			e.columnar = batch.Columnar
			e.columnarRowIdx = 0
			continue
		}
		if batch.Columnar != nil {
			optimized, filterErr := e.applyColumnarResidual(ctx, batch.Columnar)
			if filterErr != nil {
				batch.Columnar.Release()
				e.terminalError = filterErr
				_ = e.Close()
				return filterErr
			}
			if optimized {
				if batch.Columnar.RowCount == 0 {
					batch.Columnar.Release()
					continue
				}
				e.columnar = batch.Columnar
				e.columnarRowIdx = 0
				continue
			}
		}
		if batch.Columnar != nil {
			batch.Rows, err = batch.MaterializeRows()
			batch.Columnar.Release()
			if err != nil {
				e.terminalError = err
				_ = e.Close()
				return err
			}
		}
		batch.Rows, err = e.applyResidualConditions(ctx, batch.Rows)
		if err != nil {
			e.terminalError = err
			_ = e.Close()
			return err
		}
		if len(batch.Rows) > 0 && !e.firstBatchSet {
			e.runtime.RecordPhase(external.ScanPhaseFirstBatch, time.Since(e.firstBatchAt))
			e.firstBatchSet = true
		}
		e.rows = append(e.rows[:0], batch.Rows...)
		e.rowIdx = 0
	}
	e.publishMetrics()
	e.publishRuntimeStats()
	return nil
}

// NextColumnar exposes the filtered source batch to a tightly-scoped fused
// executor. It is intentionally separate from Next: ordinary plans retain the
// existing chunk contract, while the grouped columnar fast path can consume
// Arrow/Datum columns without first materializing every row.
func (e *ExternalTableReaderExec) NextColumnar(ctx context.Context) (*external.ColumnarBatch, error) {
	if e.columnarSumEnabled {
		return nil, errors.New("columnar aggregate fast path already enabled")
	}
	if e.eof {
		return nil, io.EOF
	}
	if err := e.openReader(ctx); err != nil {
		return nil, err
	}
	for {
		batch, err := e.nextSourceBatch(ctx)
		if err == io.EOF {
			e.eof = true
			closeErr := e.reader.Close()
			e.reader = nil
			if closeErr != nil {
				return nil, closeErr
			}
			e.publishMetrics()
			e.publishRuntimeStats()
			return nil, io.EOF
		}
		if err != nil {
			_ = e.Close()
			return nil, err
		}
		if batch.Columnar != nil {
			if len(e.residualConditions) > 0 {
				optimized, filterErr := e.applyColumnarResidual(ctx, batch.Columnar)
				if filterErr != nil {
					batch.Columnar.Release()
					_ = e.Close()
					return nil, filterErr
				}
				if !optimized {
					batch.Rows, err = batch.MaterializeRows()
					batch.Columnar.Release()
					if err != nil {
						_ = e.Close()
						return nil, err
					}
					batch.Columnar = nil
				}
			}
			if batch.Columnar != nil {
				if batch.Columnar.RowCount == 0 {
					batch.Columnar.Release()
					continue
				}
				e.metrics.Rows += int64(batch.Columnar.RowCount)
				if len(batch.Columnar.Columns) > 0 {
					for _, values := range batch.Columnar.Columns {
						for _, value := range values[:batch.Columnar.RowCount] {
							e.metrics.Bytes += value.EstimatedMemUsage()
						}
					}
				} else {
					e.metrics.Bytes += batch.Columnar.Bytes
				}
				return batch.Columnar, nil
			}
		}
		batch.Rows, err = e.applyResidualConditions(ctx, batch.Rows)
		if err != nil {
			_ = e.Close()
			return nil, err
		}
		if len(batch.Rows) == 0 {
			continue
		}
		// Preserve the source projection contract when a compatibility provider
		// returns rows instead of Arrow columns.
		columns := make([][]types.Datum, len(batch.Rows[0]))
		for _, row := range batch.Rows {
			for i, value := range row {
				columns[i] = append(columns[i], value)
			}
		}
		// We transposed all physical columns, not just the SQL output.
		projection := slices.Clone(e.batchProjection)
		e.metrics.Rows += int64(len(batch.Rows))
		for _, row := range batch.Rows {
			for _, value := range row {
				e.metrics.Bytes += value.EstimatedMemUsage()
			}
		}
		return &external.ColumnarBatch{RowCount: len(batch.Rows), Columns: columns, Projection: projection}, nil
	}
}

// ColumnarSourceColumn maps a planner column to its source column in a batch.
func (e *ExternalTableReaderExec) ColumnarSourceColumn(batch *external.ColumnarBatch, column *expression.Column) ([]types.Datum, bool) {
	if batch == nil || column == nil {
		return nil, false
	}
	// Typed vectors are converted only when a legacy Datum consumer explicitly
	// requests a source column. The normal columnar path can keep them typed.
	if len(batch.Columns) == 0 && len(batch.TypedColumns) > 0 {
		if _, err := batch.MaterializeRows(); err != nil {
			return nil, false
		}
	}
	source := sourceOffsetForColumn(e.tableInfo, column)
	projection := e.acceptedProjection
	if len(projection) == 0 {
		projection = batch.Projection
	}
	batchColumn := source
	if len(projection) > 0 {
		batchColumn = -1
		for i, offset := range projection {
			if offset == source {
				batchColumn = i
				break
			}
		}
	}
	if batchColumn < 0 || batchColumn >= len(batch.Columns) || len(batch.Columns[batchColumn]) < batch.RowCount {
		return nil, false
	}
	return batch.Columns[batchColumn][:batch.RowCount], true
}

// ColumnarSourceVector maps a planner column to a typed source vector without
// materializing Datum rows. It is used by the narrow partial-aggregation path;
// row consumers continue using ColumnarSourceColumn.
func (e *ExternalTableReaderExec) ColumnarSourceVector(batch *external.ColumnarBatch, column *expression.Column) (external.ColumnVector, bool) {
	if batch == nil || column == nil || len(batch.TypedColumns) == 0 {
		return external.ColumnVector{}, false
	}
	source := sourceOffsetForColumn(e.tableInfo, column)
	projection := e.acceptedProjection
	if len(projection) == 0 {
		projection = batch.Projection
	}
	batchColumn := source
	if len(projection) > 0 {
		batchColumn = -1
		for i, offset := range projection {
			if offset == source {
				batchColumn = i
				break
			}
		}
	}
	if batchColumn < 0 || batchColumn >= len(batch.TypedColumns) {
		return external.ColumnVector{}, false
	}
	vector := batch.TypedColumns[batchColumn]
	if vector.Length < batch.RowCount {
		return external.ColumnVector{}, false
	}
	return vector, true
}

func (e *ExternalTableReaderExec) nextColumnarSum(ctx context.Context, req *chunk.Chunk) error {
	if e.columnarSumDone {
		e.publishMetrics()
		e.publishRuntimeStats()
		return nil
	}
	if err := e.openReader(ctx); err != nil {
		return err
	}
	if e.metadataCountEnabled && len(e.residualConditions) == 0 {
		if metadataReader, ok := e.reader.(external.MetadataRowCountReader); ok {
			if count, exact := metadataReader.MetadataRowCount(); exact {
				e.columnarSumValue = count
				e.columnarSumSeen = true
				e.metrics.Rows = count
				closeStarted := time.Now()
				closeErr := e.reader.Close()
				e.runtime.RecordPhase(external.ScanPhaseClose, time.Since(closeStarted))
				e.reader = nil
				if closeErr != nil {
					return closeErr
				}
				e.columnarSumDone = true
				for output := range e.columnOffsets {
					value := types.NewDatum(nil)
					if output == 0 {
						value = types.NewIntDatum(e.columnarSumValue)
					}
					req.AppendDatum(output, &value)
				}
				e.publishMetrics()
				e.publishRuntimeStats()
				return nil
			}
		}
	}
	for {
		batch, err := e.reader.Next(ctx)
		if err == io.EOF {
			e.eof = true
			closeStarted := time.Now()
			closeErr := e.reader.Close()
			e.runtime.RecordPhase(external.ScanPhaseClose, time.Since(closeStarted))
			e.reader = nil
			if closeErr != nil {
				return closeErr
			}
			e.columnarSumDone = true
			if !e.columnarSumSeen && !e.columnarCountEnabled {
				e.publishMetrics()
				e.publishRuntimeStats()
				return nil
			}
			for output := range e.columnOffsets {
				value := types.NewDatum(nil)
				if e.columnarCountEnabled && output == 0 {
					value = types.NewIntDatum(e.columnarSumValue)
				} else if !e.columnarCountEnabled && e.columnOffsets[output] == e.columnarSumColumn {
					value = types.NewIntDatum(e.columnarSumValue)
				}
				req.AppendDatum(output, &value)
			}
			e.publishMetrics()
			e.publishRuntimeStats()
			return nil
		}
		if err != nil {
			return err
		}
		if batch.Columnar != nil {
			if e.columnarCountEnabled && len(e.residualConditions) == 0 {
				e.metrics.Rows += int64(batch.Columnar.RowCount)
				e.metrics.Bytes += batch.Bytes
				e.columnarSumValue += int64(batch.Columnar.RowCount)
				batch.Columnar.Release()
				continue
			}
			if len(e.residualConditions) > 0 {
				optimized, filterErr := e.applyColumnarResidual(ctx, batch.Columnar)
				if filterErr != nil {
					return filterErr
				}
				if !optimized {
					batch.Rows, err = batch.MaterializeRows()
					if err != nil {
						return err
					}
					batch.Rows, err = e.applyResidualConditions(ctx, batch.Rows)
					if err != nil {
						return err
					}
					batch.Columnar.Release()
					batch.Columnar = nil
				}
			}
			if batch.Columnar != nil {
				if e.columnarCountEnabled {
					e.metrics.Rows += int64(batch.Columnar.RowCount)
					e.metrics.Bytes += batch.Bytes
					e.columnarSumValue += int64(batch.Columnar.RowCount)
					batch.Columnar.Release()
					continue
				}
				column := e.sourceColumnValues(batch.Columnar)
				if column != nil {
					e.metrics.Rows += int64(batch.Columnar.RowCount)
					e.metrics.Bytes += batch.Bytes
					for _, value := range column {
						if value.IsNull() {
							continue
						}
						e.columnarSumValue += value.GetInt64()
						e.columnarSumSeen = true
					}
					batch.Columnar.Release()
					continue
				}
			}
			if batch.Rows == nil {
				batch.Rows, err = batch.MaterializeRows()
				if err != nil {
					return err
				}
			}
		}
		if batch.Rows != nil {
			e.metrics.Rows += int64(len(batch.Rows))
			if e.columnarCountEnabled {
				e.columnarSumValue += int64(len(batch.Rows))
				continue
			}
			for _, row := range batch.Rows {
				for _, value := range row {
					e.metrics.Bytes += value.EstimatedMemUsage()
				}
			}
		}
		for _, row := range batch.Rows {
			projected, projectErr := e.projectRow(row)
			if projectErr != nil {
				return projectErr
			}
			if value, ok := e.aggregateValueFromProjectedRow(projected); ok && !value.IsNull() {
				e.columnarSumValue += value.GetInt64()
				e.columnarSumSeen = true
			}
		}
	}
}

func (e *ExternalTableReaderExec) aggregateValueFromProjectedRow(row []types.Datum) (types.Datum, bool) {
	for output, source := range e.columnOffsets {
		if source == e.columnarSumColumn && output < len(row) {
			return row[output], true
		}
	}
	return types.Datum{}, false
}

func (e *ExternalTableReaderExec) sourceColumnValues(batch *external.ColumnarBatch) []types.Datum {
	projection := e.acceptedProjection
	if len(projection) == 0 {
		projection = batch.Projection
	}
	if len(projection) == 0 {
		if e.columnarSumColumn < len(batch.Columns) {
			return batch.Columns[e.columnarSumColumn]
		}
		return nil
	}
	for batchColumn, sourceColumn := range projection {
		if sourceColumn == e.columnarSumColumn && batchColumn < len(batch.Columns) {
			values := batch.Columns[batchColumn]
			if len(values) < batch.RowCount {
				return nil
			}
			return values[:batch.RowCount]
		}
	}
	return nil
}

// appendColumnarRow writes one source columnar row directly into the TiDB
// chunk. This avoids constructing an intermediate [][]Datum row slice for
// scans that have no residual predicate; the chunk remains column-oriented
// while the source batch is consumed.
func (e *ExternalTableReaderExec) appendColumnarRow(req *chunk.Chunk, batch *external.ColumnarBatch, row int) error {
	if batch == nil || row < 0 || row >= batch.RowCount {
		return errors.Errorf("invalid external columnar row %d", row)
	}
	req.SetNumVirtualRows(req.GetNumVirtualRows() + 1)
	for output, offset := range e.columnOffsets {
		if offset == -1 {
			req.AppendInt64(output, 0)
			continue
		}
		pos := e.batchPosition(offset)
		var datum types.Datum
		switch {
		case pos >= 0 && pos < len(batch.TypedColumns):
			value, err := batch.TypedColumns[pos].ValueAt(row)
			if err != nil {
				return err
			}
			datum = value
		case pos >= 0 && pos < len(batch.Columns) && row < len(batch.Columns[pos]):
			datum = batch.Columns[pos][row]
		default:
			return errors.Errorf("external columnar batch has no source column offset %d", offset)
		}
		req.AppendDatum(output, &datum)
		e.metrics.Bytes += datum.EstimatedMemUsage()
	}
	e.metrics.Rows++
	return nil
}

func (e *ExternalTableReaderExec) applyResidualConditions(ctx context.Context, rows [][]types.Datum) ([][]types.Datum, error) {
	if len(e.residualConditions) == 0 {
		return rows, nil
	}
	filtered := make([][]types.Datum, 0, len(rows))
	if e.evalContext == nil {
		return nil, errors.New("external residual evaluation context is missing")
	}
	evalCtx := e.evalContext
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		residualRow := e.rowForResidual(row)
		matched, _, err := expression.EvalBool(evalCtx, e.residualConditions, chunk.MutRowFromDatums(residualRow).ToRow())
		if err != nil {
			return nil, err
		}
		if matched {
			filtered = append(filtered, row)
		}
	}
	return filtered, nil
}

// applyColumnarResidual evaluates residual predicates directly against a
// columnar batch. It returns optimized=false when the batch cannot be mapped
// to the expression schema; callers must then use the authoritative row
// evaluator. Keeping that fallback makes this path an optimization only and
// preserves SQL semantics for unusual projections or expression shapes.
func (e *ExternalTableReaderExec) applyColumnarResidual(ctx context.Context, batch *external.ColumnarBatch) (optimized bool, err error) {
	if batch == nil || len(e.residualConditions) == 0 {
		return false, nil
	}
	if batch.RowCount < 0 {
		return false, nil
	}
	if len(batch.Columns) == 0 && len(batch.TypedColumns) > 0 {
		if _, err := batch.MaterializeRows(); err != nil {
			return false, err
		}
	}
	if e.evalContext == nil {
		return false, errors.New("external residual evaluation context is missing")
	}
	for _, condition := range e.residualConditions {
		if !condition.Vectorized() {
			return false, nil
		}
	}
	if optimized, err := e.applyDirectIntegerResidual(ctx, batch); optimized || err != nil {
		return optimized, err
	}

	// Expressions retain the original table-column offsets. Build a chunk with
	// those offsets (including null placeholders for gaps) and map the source
	// projection into it, so VecEvalBool can execute without row materialization.
	columns := make([]*expression.Column, 0)
	for _, condition := range e.residualConditions {
		columns = append(columns, expression.ExtractColumns(condition)...)
	}
	if len(columns) == 0 {
		return false, nil
	}
	maxIndex := -1
	columnSources := make(map[int]int, len(columns))
	fieldTypes := make([]*types.FieldType, 0)
	for _, column := range columns {
		if column.Index > maxIndex {
			maxIndex = column.Index
		}
		columnSources[column.Index] = sourceOffsetForColumn(e.tableInfo, column)
	}
	if maxIndex < 0 {
		return false, nil
	}
	fieldTypes = make([]*types.FieldType, maxIndex+1)
	for i := range fieldTypes {
		fieldTypes[i] = types.NewFieldType(mysql.TypeLonglong)
	}
	for _, column := range columns {
		if column.RetType != nil {
			fieldTypes[column.Index] = column.RetType
		}
	}

	projection := e.acceptedProjection
	if len(projection) == 0 {
		projection = batch.Projection
	}
	sourceToBatch := make(map[int]int, len(projection))
	if len(projection) == 0 {
		for source := range batch.Columns {
			sourceToBatch[source] = source
		}
	} else {
		for batchColumn, source := range projection {
			if batchColumn < len(batch.Columns) {
				sourceToBatch[source] = batchColumn
			}
		}
	}
	for _, column := range columns {
		if _, ok := sourceToBatch[columnSources[column.Index]]; !ok {
			return false, nil
		}
	}
	for _, batchColumn := range sourceToBatch {
		if batchColumn < 0 || batchColumn >= len(batch.Columns) || len(batch.Columns[batchColumn]) < batch.RowCount {
			return false, nil
		}
	}

	input := chunk.NewChunkWithCapacity(fieldTypes, batch.RowCount)
	for index := 0; index <= maxIndex; index++ {
		// A column index not present in the residual expression list is a
		// planner gap. Keep it as NULL so VecEvalBool cannot accidentally read
		// an unrelated projected column.
		source, hasSource := columnSources[index]
		batchColumn, ok := sourceToBatch[source]
		for row := 0; row < batch.RowCount; row++ {
			if row&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			var value types.Datum
			if hasSource && ok && batchColumn < len(batch.Columns) && row < len(batch.Columns[batchColumn]) {
				value = batch.Columns[batchColumn][row]
			} else {
				value = types.NewDatum(nil)
			}
			input.AppendDatum(index, &value)
		}
	}
	vecEnabled := true
	if e.vars != nil {
		vecEnabled = e.vars.EnableVectorizedExpression
	}
	selected, _, err := expression.VecEvalBool(e.evalContext, vecEnabled, e.residualConditions, input, nil, nil)
	if err != nil {
		return false, err
	}
	kept := 0
	for _, ok := range selected {
		if ok {
			kept++
		}
	}
	if kept == batch.RowCount {
		return true, nil
	}
	for column := range batch.Columns {
		values := batch.Columns[column]
		write := 0
		for row, ok := range selected {
			if ok {
				values[write] = values[row]
				write++
			}
		}
		batch.Columns[column] = values[:write]
	}
	batch.RowCount = kept
	return true, nil
}

// applyDirectIntegerResidual handles the hottest residual shape without
// constructing a temporary row-oriented chunk: one integer column compared
// with one integer constant. More complex predicates continue through the
// general VecEvalBool path below, preserving all SQL conversion/collation
// semantics.
func (e *ExternalTableReaderExec) applyDirectIntegerResidual(ctx context.Context, batch *external.ColumnarBatch) (bool, error) {
	if len(e.residualConditions) != 1 {
		return false, nil
	}
	scalar, ok := e.residualConditions[0].(*expression.ScalarFunction)
	if !ok || len(scalar.GetArgs()) != 2 {
		return false, nil
	}
	var column *expression.Column
	var constant *expression.Constant
	if c, ok := scalar.GetArgs()[0].(*expression.Column); ok {
		column = c
		constant, _ = scalar.GetArgs()[1].(*expression.Constant)
	}
	if column == nil || constant == nil || column.RetType == nil || column.RetType.EvalType() != types.ETInt || constant.Value.IsNull() || constant.Value.Kind() != types.KindInt64 {
		return false, nil
	}
	source := sourceOffsetForColumn(e.tableInfo, column)
	projection := e.acceptedProjection
	if len(projection) == 0 {
		projection = batch.Projection
	}
	batchColumn := source
	if len(projection) > 0 {
		batchColumn = -1
		for i, sourceOffset := range projection {
			if sourceOffset == source {
				batchColumn = i
				break
			}
		}
	}
	if batchColumn < 0 || batchColumn >= len(batch.Columns) || len(batch.Columns[batchColumn]) < batch.RowCount {
		return false, nil
	}
	switch scalar.FuncName.L {
	case ast.EQ, ast.GE, ast.GT, ast.LE, ast.LT:
	default:
		return false, nil
	}
	threshold := constant.Value.GetInt64()
	selected := batch.Columns[batchColumn]
	write := 0
	for row := 0; row < batch.RowCount; row++ {
		if row&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		value := selected[row]
		keep := false
		if !value.IsNull() {
			left := value.GetInt64()
			switch scalar.FuncName.L {
			case ast.EQ:
				keep = left == threshold
			case ast.GE:
				keep = left >= threshold
			case ast.GT:
				keep = left > threshold
			case ast.LE:
				keep = left <= threshold
			case ast.LT:
				keep = left < threshold
			}
		}
		if keep {
			for col := range batch.Columns {
				batch.Columns[col][write] = batch.Columns[col][row]
			}
			write++
		}
	}
	batch.RowCount = write
	return true, nil
}

func (e *ExternalTableReaderExec) sourceProjection() []int {
	seen := make(map[int]struct{}, len(e.columnOffsets))
	projection := make([]int, 0, len(e.columnOffsets))
	add := func(offset int) {
		if offset >= 0 {
			if _, ok := seen[offset]; !ok {
				seen[offset] = struct{}{}
				projection = append(projection, offset)
			}
		}
	}
	for _, offset := range e.columnOffsets {
		add(offset)
	}
	for _, condition := range e.residualConditions {
		for _, column := range expression.ExtractColumns(condition) {
			add(sourceOffsetForColumn(e.tableInfo, column))
		}
	}
	slices.Sort(projection)
	return projection
}

func (e *ExternalTableReaderExec) rowForResidual(row []types.Datum) []types.Datum {
	maxIndex := -1
	columns := make([]*expression.Column, 0)
	for _, condition := range e.residualConditions {
		columns = append(columns, expression.ExtractColumns(condition)...)
	}
	for _, column := range columns {
		if column.Index > maxIndex {
			maxIndex = column.Index
		}
	}
	if maxIndex < 0 {
		return row
	}
	full := make([]types.Datum, maxIndex+1)
	for _, column := range columns {
		source := sourceOffsetForColumn(e.tableInfo, column)
		rowOffset := e.batchPosition(source)
		if column.Index >= 0 && rowOffset >= 0 && rowOffset < len(row) {
			full[column.Index] = row[rowOffset]
		}
	}
	return full
}

func (e *ExternalTableReaderExec) projectRow(row []types.Datum) ([]types.Datum, error) {
	if len(e.columnOffsets) == 0 {
		return row, nil
	}
	projected := make([]types.Datum, len(e.columnOffsets))
	for i, offset := range e.columnOffsets {
		if offset == -1 {
			projected[i] = types.NewIntDatum(0)
			continue
		}
		rowOffset := e.batchPosition(offset)
		if rowOffset < 0 || rowOffset >= len(row) {
			return nil, errors.Errorf("external batch row has %d columns, requested source column offset %d", len(row), offset)
		}
		projected[i] = row[rowOffset]
	}
	return projected, nil
}

// Close releases statement-local rows.
func (e *ExternalTableReaderExec) Close() error {
	var err error
	e.publishMetrics()
	if e.reader != nil {
		started := time.Now()
		err = e.reader.Close()
		e.terminalError = err
		e.runtime.RecordPhase(external.ScanPhaseClose, time.Since(started))
		e.captureDiagnostic()
		e.reader = nil
		// Close may be the terminal path for an upper LIMIT that intentionally
		// stops remaining splits. Publish the post-close diagnostic so metrics and
		// runtime surfaces retain the controller's final state/counters.
		e.publishMetrics()
	}
	if e.statementScope != nil {
		_ = e.statementScope.Close()
		e.statementScope = nil
	}
	e.publishRuntimeStats()
	e.rows = nil
	e.batchProjection = nil
	e.rowIdx = 0
	if e.columnar != nil {
		e.columnar.Release()
	}
	e.columnar = nil
	e.columnarRowIdx = 0
	e.eof = false
	return err
}

func (e *ExternalTableReaderExec) publishMetrics() {
	if e.tableInfo == nil {
		return
	}
	metrics := e.metrics
	if e.reader != nil {
		if provider, ok := e.reader.(external.ScanMetricsProvider); ok {
			sourceMetrics := provider.ScanMetrics()
			metrics.SnapshotID = sourceMetrics.SnapshotID
			metrics.SelectedFiles = sourceMetrics.SelectedFiles
			metrics.PrunedFiles = sourceMetrics.PrunedFiles
			metrics.ReadFiles = sourceMetrics.ReadFiles
			metrics.SelectedRowGroups = sourceMetrics.SelectedRowGroups
			metrics.PrunedRowGroups = sourceMetrics.PrunedRowGroups
			metrics.RetainedUncertainRowGroups = sourceMetrics.RetainedUncertainRowGroups
			metrics.SelectedPages = sourceMetrics.SelectedPages
			metrics.PrunedPages = sourceMetrics.PrunedPages
			metrics.RetainedUncertainPages = sourceMetrics.RetainedUncertainPages
			metrics.RemoteRequests = sourceMetrics.RemoteRequests
			metrics.RemoteBytes = sourceMetrics.RemoteBytes
			metrics.Prefetches = sourceMetrics.Prefetches
			metrics.CacheHits = sourceMetrics.CacheHits
			metrics.CacheMisses = sourceMetrics.CacheMisses
			metrics.CacheEvictions = sourceMetrics.CacheEvictions
			metrics.MetadataWorkers = sourceMetrics.MetadataWorkers
			metrics.MetadataThreshold = sourceMetrics.MetadataThreshold
			metrics.Fallbacks = sourceMetrics.Fallbacks
			if sourceMetrics.PushedDown != "" {
				metrics.PushedDown = sourceMetrics.PushedDown
			}
			if sourceMetrics.Residual != "" {
				metrics.Residual = sourceMetrics.Residual
			}
		}
		e.captureDiagnostic()
	}
	e.publishPushdownDiagnostic()
	// A failed or cancelled scan must not publish partial rows/bytes as if they
	// were a successful result. Selected/pruned facts remain useful for
	// diagnosis, while delivered counters are fail-closed.
	if e.diagnosticSet && (e.diagnostic.FinalState == externalscan.StateFailed || e.diagnostic.FinalState == externalscan.StateCancelled) {
		metrics.Rows = 0
		metrics.Bytes = 0
		metrics.ReadFiles = 0
	}
	if e.terminalError != nil {
		metrics.Rows = 0
		metrics.Bytes = 0
		metrics.ReadFiles = 0
	}
	if e.diagnosticSet {
		external.SetScanDiagnostic(e.tableInfo.ID, e.diagnostic)
	}
	e.metrics = metrics
	external.SetScanMetrics(e.tableInfo.ID, metrics)
}

func (e *ExternalTableReaderExec) publishRuntimeStats() {
	if e.scanPlanID <= 0 || e.runtimeColl == nil {
		return
	}
	stats := e.runtime.Snapshot()
	if e.diagnosticSet {
		stats.SourceCatalogUUID = e.diagnostic.SourceIdentity.CatalogUUID
		stats.SourceNamespace = strings.Join(e.diagnostic.SourceIdentity.Namespace, ".")
		stats.SourceTable = e.diagnostic.SourceIdentity.Table
		stats.SnapshotID = e.diagnostic.SnapshotID
		stats.SplitCount = e.diagnostic.SplitCount
		stats.Concurrency = e.diagnostic.Concurrency
		stats.Cancellation = e.diagnostic.Cancellation
		stats.BackpressureEvents = e.diagnostic.BackpressureEvents
		stats.ResourceLimitEvents = e.diagnostic.ResourceLimitEvents
		stats.FinalState = string(e.diagnostic.FinalState)
	}
	stats.Rows = e.metrics.Rows
	stats.Bytes = e.metrics.Bytes
	stats.SelectedFiles = e.metrics.SelectedFiles
	stats.PrunedFiles = e.metrics.PrunedFiles
	stats.ReadFiles = e.metrics.ReadFiles
	stats.SelectedRowGroups = e.metrics.SelectedRowGroups
	stats.PrunedRowGroups = e.metrics.PrunedRowGroups
	stats.RetainedUncertainRowGroups = e.metrics.RetainedUncertainRowGroups
	stats.SelectedPages = e.metrics.SelectedPages
	stats.PrunedPages = e.metrics.PrunedPages
	stats.RetainedUncertainPages = e.metrics.RetainedUncertainPages
	if stats == (external.ScanRuntimeStats{}) {
		return
	}
	if e.runtimeGroup == nil {
		e.runtimeGroup = &externalTaskRuntimeStats{stats: stats}
		e.runtimeColl.RegisterStats(e.scanPlanID, e.runtimeGroup)
		return
	}
	e.runtimeGroup.stats = stats
}

func (e *ExternalTableReaderExec) publishPushdownDiagnostic() {
	if e.negotiatedPushdown == nil {
		return
	}
	requested := make([]string, 0, 3)
	accepted := make([]string, 0, 3)
	if len(e.negotiatedPushdown.Projection) > 0 {
		requested = append(requested, "projection")
	}
	if e.pushdownFilter != "" {
		requested = append(requested, "filter")
	}
	if e.negotiatedPushdown.Limit > 0 {
		requested = append(requested, "limit")
	}
	if len(e.negotiatedPushdown.AcceptedProjection) > 0 {
		accepted = append(accepted, "projection")
	}
	if e.negotiatedPushdown.AcceptedFilter != "" {
		accepted = append(accepted, "filter")
	}
	if e.negotiatedPushdown.LimitAccepted {
		accepted = append(accepted, "limit")
	}
	fallbacks := make(map[string]int64, len(e.negotiatedPushdown.FallbackReasons))
	for _, reason := range e.negotiatedPushdown.FallbackReasons {
		fallbacks[string(reason)]++
	}
	pushdown := e.diagnostic.Pushdown
	pushdown.RequestedOperations = requested
	pushdown.AcceptedOperations = accepted
	pushdown.ResidualFilter = e.negotiatedPushdown.ResidualFilter
	if len(pushdown.Fallbacks) == 0 {
		pushdown.Fallbacks = fallbacks
	} else {
		for reason, count := range fallbacks {
			pushdown.Fallbacks[reason] += count
		}
	}
	e.diagnostic.Pushdown = pushdown
}

func (e *ExternalTableReaderExec) AddColumnarAggregateDiagnostic(rows, groups int64) {
	e.diagnostic.Columnar.BatchAggregateRows += rows
	e.diagnostic.Columnar.BatchAggregateGroups += groups
	e.diagnosticSet = true
}

func (e *ExternalTableReaderExec) captureDiagnostic() {
	if e.reader == nil {
		return
	}
	if diagnosticProvider, ok := e.reader.(external.ScanDiagnosticProvider); ok {
		priorColumnar := e.diagnostic.Columnar
		e.diagnostic = diagnosticProvider.ScanDiagnostic()
		e.diagnostic.Columnar.BatchAggregateRows += priorColumnar.BatchAggregateRows
		e.diagnostic.Columnar.BatchAggregateGroups += priorColumnar.BatchAggregateGroups
		e.diagnosticSet = true
		if e.diagnosticSink != nil {
			_ = e.diagnosticSink.Set("snapshot_id", e.diagnostic.SnapshotID)
			_ = e.diagnosticSink.Set("source_identity", e.diagnostic.SourceIdentity.Table)
		}
	}
	if e.diagnosticSink != nil && e.negotiatedPushdown != nil {
		accepted := make([]string, 0, 4)
		if len(e.negotiatedPushdown.AcceptedProjection) > 0 {
			accepted = append(accepted, "projection")
		}
		if e.negotiatedPushdown.AcceptedFilter != "" {
			accepted = append(accepted, "filter")
		}
		if e.negotiatedPushdown.LimitAccepted {
			accepted = append(accepted, "limit")
		}
		if e.negotiatedPushdown.RowCountAccepted {
			accepted = append(accepted, "row_count")
		}
		if e.negotiatedPushdown.JoinKeySetAccepted {
			accepted = append(accepted, "join_key_collection")
		}
		_ = e.diagnosticSink.Set("accepted_operations", strings.Join(accepted, ","))
		_ = e.diagnosticSink.Set("fallback_reason", string(e.negotiatedPushdown.FallbackReason))
	}
}

func (e *ExternalTableReaderExec) DiagnosticSnapshot() external.DiagnosticSnapshot {
	if e.diagnosticSink == nil {
		return external.DiagnosticSnapshot{Fields: map[string]string{}}
	}
	return e.diagnosticSink.Snapshot()
}

type externalScanRuntimeRecorder struct {
	mu    sync.Mutex
	stats external.ScanRuntimeStats
}

func (r *externalScanRuntimeRecorder) Reset() {
	r.mu.Lock()
	r.stats = external.ScanRuntimeStats{}
	r.mu.Unlock()
}

func (r *externalScanRuntimeRecorder) RecordPhase(phase external.ScanPhase, elapsed time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch phase {
	case external.ScanPhaseCatalog:
		r.stats.Catalog += elapsed
	case external.ScanPhaseManifest:
		r.stats.Manifest += elapsed
	case external.ScanPhasePrune:
		r.stats.Prune += elapsed
	case external.ScanPhaseFooter:
		r.stats.Footer += elapsed
	case external.ScanPhaseRowGroupPrune:
		r.stats.RowGroupPrune += elapsed
	case external.ScanPhaseRead:
		r.stats.Read += elapsed
	case external.ScanPhaseDecode:
		r.stats.Decode += elapsed
	case external.ScanPhaseConvert:
		r.stats.Convert += elapsed
	case external.ScanPhaseFirstBatch:
		if elapsed > r.stats.FirstBatch {
			r.stats.FirstBatch = elapsed
		}
	case external.ScanPhaseClose:
		r.stats.Close += elapsed
	}
}

func (r *externalScanRuntimeRecorder) RecordRetry() {
	r.mu.Lock()
	r.stats.Retries++
	r.mu.Unlock()
}

func (r *externalScanRuntimeRecorder) Snapshot() external.ScanRuntimeStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// externalTaskRuntimeStats is rendered by RootRuntimeStats alongside the
// native time/loops fields, preserving TiDB's existing EXPLAIN ANALYZE shape.
type externalTaskRuntimeStats struct {
	stats external.ScanRuntimeStats
}

func (s *externalTaskRuntimeStats) String() string {
	fields := make([]string, 0, 16)
	if s.stats.SourceCatalogUUID != "" {
		fields = append(fields, "catalog_uuid:"+s.stats.SourceCatalogUUID)
	}
	if s.stats.SourceNamespace != "" {
		fields = append(fields, "namespace:"+s.stats.SourceNamespace)
	}
	if s.stats.SourceTable != "" {
		fields = append(fields, "table:"+s.stats.SourceTable)
	}
	if s.stats.SnapshotID != "" {
		fields = append(fields, "snapshot:"+s.stats.SnapshotID)
	}
	appendDuration := func(name string, value time.Duration) {
		if value > 0 {
			fields = append(fields, name+":"+execdetails.FormatDuration(value))
		}
	}
	appendDuration("catalog", s.stats.Catalog)
	appendDuration("manifest", s.stats.Manifest)
	appendDuration("prune", s.stats.Prune)
	appendDuration("footer", s.stats.Footer)
	appendDuration("row_group_prune", s.stats.RowGroupPrune)
	appendDuration("read", s.stats.Read)
	appendDuration("decode", s.stats.Decode)
	appendDuration("convert", s.stats.Convert)
	appendDuration("first_batch", s.stats.FirstBatch)
	appendDuration("close", s.stats.Close)
	fields = append(fields,
		"rows:"+strconv.FormatInt(s.stats.Rows, 10),
		"bytes:"+memory.FormatBytes(s.stats.Bytes),
		"selected_files:"+strconv.FormatInt(s.stats.SelectedFiles, 10),
		"pruned_files:"+strconv.FormatInt(s.stats.PrunedFiles, 10),
		"read_files:"+strconv.FormatInt(s.stats.ReadFiles, 10),
		"selected_row_groups:"+strconv.FormatInt(s.stats.SelectedRowGroups, 10),
		"pruned_row_groups:"+strconv.FormatInt(s.stats.PrunedRowGroups, 10),
		"retained_uncertain_row_groups:"+strconv.FormatInt(s.stats.RetainedUncertainRowGroups, 10),
		"selected_pages:"+strconv.FormatInt(s.stats.SelectedPages, 10),
		"pruned_pages:"+strconv.FormatInt(s.stats.PrunedPages, 10),
		"retained_uncertain_pages:"+strconv.FormatInt(s.stats.RetainedUncertainPages, 10),
		"retries:"+strconv.FormatInt(s.stats.Retries, 10),
		"splits:"+strconv.FormatInt(s.stats.SplitCount, 10),
		"concurrency:"+strconv.FormatInt(s.stats.Concurrency, 10),
		"cancelled:"+strconv.FormatBool(s.stats.Cancellation),
		"backpressure:"+strconv.FormatInt(s.stats.BackpressureEvents, 10),
		"resource_limits:"+strconv.FormatInt(s.stats.ResourceLimitEvents, 10),
		"state:"+s.stats.FinalState,
	)
	return "external_task:{" + strings.Join(fields, ", ") + "}"
}

func (s *externalTaskRuntimeStats) Merge(other execdetails.RuntimeStats) {
	tmp, ok := other.(*externalTaskRuntimeStats)
	if !ok {
		return
	}
	s.stats.Catalog += tmp.stats.Catalog
	if tmp.stats.SourceCatalogUUID != "" {
		s.stats.SourceCatalogUUID = tmp.stats.SourceCatalogUUID
	}
	if tmp.stats.SourceNamespace != "" {
		s.stats.SourceNamespace = tmp.stats.SourceNamespace
	}
	if tmp.stats.SourceTable != "" {
		s.stats.SourceTable = tmp.stats.SourceTable
	}
	if tmp.stats.SnapshotID != "" {
		s.stats.SnapshotID = tmp.stats.SnapshotID
	}
	s.stats.Manifest += tmp.stats.Manifest
	s.stats.Prune += tmp.stats.Prune
	s.stats.Footer += tmp.stats.Footer
	s.stats.RowGroupPrune += tmp.stats.RowGroupPrune
	s.stats.Read += tmp.stats.Read
	s.stats.Decode += tmp.stats.Decode
	s.stats.Convert += tmp.stats.Convert
	if tmp.stats.FirstBatch > s.stats.FirstBatch {
		s.stats.FirstBatch = tmp.stats.FirstBatch
	}
	s.stats.Close += tmp.stats.Close
	s.stats.Rows += tmp.stats.Rows
	s.stats.Bytes += tmp.stats.Bytes
	s.stats.SelectedFiles += tmp.stats.SelectedFiles
	s.stats.PrunedFiles += tmp.stats.PrunedFiles
	s.stats.ReadFiles += tmp.stats.ReadFiles
	s.stats.SelectedRowGroups += tmp.stats.SelectedRowGroups
	s.stats.PrunedRowGroups += tmp.stats.PrunedRowGroups
	s.stats.RetainedUncertainRowGroups += tmp.stats.RetainedUncertainRowGroups
	s.stats.SelectedPages += tmp.stats.SelectedPages
	s.stats.PrunedPages += tmp.stats.PrunedPages
	s.stats.RetainedUncertainPages += tmp.stats.RetainedUncertainPages
	s.stats.Retries += tmp.stats.Retries
	s.stats.SplitCount += tmp.stats.SplitCount
	if tmp.stats.Concurrency > s.stats.Concurrency {
		s.stats.Concurrency = tmp.stats.Concurrency
	}
	s.stats.Cancellation = s.stats.Cancellation || tmp.stats.Cancellation
	s.stats.BackpressureEvents += tmp.stats.BackpressureEvents
	s.stats.ResourceLimitEvents += tmp.stats.ResourceLimitEvents
	if tmp.stats.FinalState != "" {
		s.stats.FinalState = tmp.stats.FinalState
	}
}

func (s *externalTaskRuntimeStats) Clone() execdetails.RuntimeStats {
	copy := *s
	return &copy
}

func (*externalTaskRuntimeStats) Tp() int { return execdetails.TpExternalScanRuntimeStats }
