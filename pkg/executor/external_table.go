// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor

import (
	"context"
	"io"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
)

// ExternalTableReaderExec reads batches from the process-local External Source
// seam. It is deliberately small: planning and source-specific behavior stay
// behind external.TableProvider.
type ExternalTableReaderExec struct {
	exec.BaseExecutorV2
	tableInfo     *model.TableInfo
	reader        external.BatchReader
	rows          [][]types.Datum
	rowIdx        int
	eof           bool
	columnOffsets []int
	metrics       external.ScanMetrics
	scanStats     *execdetails.BasicRuntimeStats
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
		columnOffsets[i] = column.Index
	}
	reader := &ExternalTableReaderExec{
		BaseExecutorV2: exec.NewBaseExecutorV2(vars, schema, id),
		tableInfo:      tableInfo,
		columnOffsets:  columnOffsets,
	}
	if vars.StmtCtx.RuntimeStatsColl != nil && scanPlanID > 0 {
		reader.scanStats = vars.StmtCtx.RuntimeStatsColl.GetBasicRuntimeStats(scanPlanID)
	}
	return reader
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
	e.eof = false
	e.metrics = external.ScanMetrics{}
	external.ResetScanMetrics(e.tableInfo.ID)
	return nil
}

func (e *ExternalTableReaderExec) openReader(ctx context.Context) error {
	if e.reader != nil {
		return nil
	}
	reader, err := external.NewReader(ctx, e.tableInfo)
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

// Next returns one chunk of mock External Source rows.
func (e *ExternalTableReaderExec) Next(ctx context.Context, req *chunk.Chunk) error {
	start := time.Now()
	defer func() {
		if e.scanStats != nil {
			e.scanStats.Record(time.Since(start), req.NumRows())
		}
	}()
	if err := ctx.Err(); err != nil {
		_ = e.Close()
		return err
	}
	if err := e.openReader(ctx); err != nil {
		return err
	}
	req.GrowAndReset(e.MaxChunkSize())
	requiredRows := req.RequiredRows()
	if requiredRows <= 0 || requiredRows > e.MaxChunkSize() {
		requiredRows = e.MaxChunkSize()
	}
	for req.NumRows() < requiredRows {
		for e.rowIdx < len(e.rows) && req.NumRows() < requiredRows {
			row, err := e.projectRow(e.rows[e.rowIdx])
			if err != nil {
				return err
			}
			req.AppendRow(chunk.MutRowFromDatums(row).ToRow())
			e.metrics.Rows++
			for _, datum := range row {
				e.metrics.Bytes += datum.EstimatedMemUsage()
			}
			e.rowIdx++
		}
		if req.NumRows() >= requiredRows || e.eof {
			break
		}
		batch, err := e.reader.Next(ctx)
		if err == io.EOF {
			e.eof = true
			e.publishMetrics()
			if closeErr := e.reader.Close(); closeErr != nil {
				return closeErr
			}
			e.reader = nil
			break
		}
		if err != nil {
			_ = e.Close()
			return err
		}
		e.rows = append(e.rows[:0], batch.Rows...)
		e.rowIdx = 0
	}
	return nil
}

func (e *ExternalTableReaderExec) projectRow(row []types.Datum) ([]types.Datum, error) {
	if len(e.columnOffsets) == 0 {
		return row, nil
	}
	projected := make([]types.Datum, len(e.columnOffsets))
	for i, offset := range e.columnOffsets {
		if offset < 0 || offset >= len(row) {
			return nil, errors.Errorf("external batch row has %d columns, requested column offset %d", len(row), offset)
		}
		projected[i] = row[offset]
	}
	return projected, nil
}

// Close releases statement-local rows.
func (e *ExternalTableReaderExec) Close() error {
	var err error
	e.publishMetrics()
	if e.reader != nil {
		err = e.reader.Close()
		e.reader = nil
	}
	e.rows = nil
	e.rowIdx = 0
	e.eof = false
	return err
}

func (e *ExternalTableReaderExec) publishMetrics() {
	if e.tableInfo == nil || e.reader == nil {
		return
	}
	metrics := e.metrics
	if provider, ok := e.reader.(external.ScanMetricsProvider); ok {
		sourceMetrics := provider.ScanMetrics()
		metrics.SnapshotID = sourceMetrics.SnapshotID
		metrics.SelectedFiles = sourceMetrics.SelectedFiles
		metrics.PrunedFiles = sourceMetrics.PrunedFiles
		metrics.ReadFiles = sourceMetrics.ReadFiles
		metrics.PushedDown = sourceMetrics.PushedDown
		metrics.Residual = sourceMetrics.Residual
	}
	external.SetScanMetrics(e.tableInfo.ID, metrics)
}
