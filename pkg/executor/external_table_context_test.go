// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync/atomic"
	"testing"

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
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestExternalProjectionUnsupportedInputIsNotEOF(t *testing.T) {
	proj := &ProjectionExec{}
	proj.SetAllChildren([]exec.Executor{&TableReaderExecutor{}})
	_, err := proj.NextColumnar(context.Background())
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
}

func TestExternalTableReaderExecUsesPhysicalBatchLayout(t *testing.T) {
	ctx := context.Background()
	key := &expression.Column{Index: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	reader := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(key), 1,
		&model.TableInfo{}, []*expression.Column{key}, 0)
	provider := external.MockProvider{Batches: []external.ExternalBatch{
		{Columnar: &external.ColumnarBatch{RowCount: 1, Projection: []int{1}, Columns: [][]types.Datum{{types.NewIntDatum(10)}}}},
		// The next batch is a full row. Neither the previous projection nor
		// the consumer's request for just column 1 describes its layout.
		{Rows: [][]types.Datum{types.MakeDatums(int64(1), int64(90))}},
	}}
	var err error
	reader.reader, err = provider.NewReader(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, reader.reader.Open(ctx))
	defer func() { require.NoError(t, reader.Close()) }()
	for _, want := range []int64{10, 90} {
		batch, err := reader.NextColumnar(ctx)
		require.NoError(t, err)
		values, ok := reader.ColumnarSourceColumn(batch, key)
		require.True(t, ok)
		require.Equal(t, want, values[0].GetInt64())
		batch.Release()
	}
	_, err = reader.NextColumnar(ctx)
	require.ErrorIs(t, err, io.EOF)
}

func TestExternalTableReaderExecPassesPinnedContextToProvider(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("executor-pinned", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return executorPinnedProvider{}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("executor-pinned") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "executor-pinned",
	})
	require.NoError(t, err)

	tableInfo := &model.TableInfo{ID: 1001, ExternalConnector: "executor-pinned"}
	exec, err := newExternalTableReaderExecFromPlan(variable.NewSessionVars(nil), expression.NewSchema(), 1, tableInfo, nil, 0, &objectContext)
	require.NoError(t, err)
	require.NoError(t, exec.openReader(context.Background()))
	batch, err := exec.reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(101), batch.Rows[0][0].GetInt64())
	require.NoError(t, exec.Close())
}

func TestExternalTableReaderExecSynthesizesExtraHandleColumn(t *testing.T) {
	column := &expression.Column{ID: model.ExtraHandleID, Index: 1}
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	row, err := exec.projectRow([]types.Datum{types.NewIntDatum(7)})
	require.NoError(t, err)
	require.Len(t, row, 1)
	require.Equal(t, int64(0), row[0].GetInt64())
}

func TestExternalTableReaderExecVectorizedColumnarResidual(t *testing.T) {
	sctx := mock.NewContext()
	vars := variable.NewSessionVars(nil)
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	constant := &expression.Constant{Value: types.NewIntDatum(3), RetType: types.NewFieldType(mysql.TypeLonglong)}
	condition := expression.NewFunctionInternal(sctx, ast.GE, types.NewFieldType(mysql.TypeTiny), column, constant)
	reader := newExternalTableReaderExec(vars, expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	reader.SetEvalContext(sctx.GetExprCtx().GetEvalCtx())
	reader.SetResidualConditions([]expression.Expression{condition})
	reader.acceptedProjection = []int{0}
	batch := &external.ColumnarBatch{RowCount: 5, Projection: []int{0}, Columns: [][]types.Datum{{
		types.NewIntDatum(1), types.NewIntDatum(3), types.NewIntDatum(4), types.NewIntDatum(2), types.NewIntDatum(8),
	}}}
	optimized, err := reader.applyColumnarResidual(context.Background(), batch)
	require.NoError(t, err)
	require.True(t, optimized)
	require.Equal(t, 3, batch.RowCount)
	require.Equal(t, []int64{3, 4, 8}, []int64{batch.Columns[0][0].GetInt64(), batch.Columns[0][1].GetInt64(), batch.Columns[0][2].GetInt64()})
}

func TestExternalTableReaderExecVectorizedResidualUsesSourceOffsetAfterPrune(t *testing.T) {
	sctx := mock.NewContext()
	vars := variable.NewSessionVars(nil)
	// payload is source column offset 1, but appears at compact child index 0
	// after pruning id. The residual expression must still read payload.
	payload := &expression.Column{ID: 11, Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	constant := &expression.Constant{Value: types.NewIntDatum(3), RetType: types.NewFieldType(mysql.TypeLonglong)}
	condition := expression.NewFunctionInternal(sctx, ast.GE, types.NewFieldType(mysql.TypeTiny), payload, constant)
	tableInfo := &model.TableInfo{Columns: []*model.ColumnInfo{
		{ID: 10, Offset: 0, FieldType: *types.NewFieldType(mysql.TypeLonglong)},
		{ID: 11, Offset: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong)},
	}}
	reader := newExternalTableReaderExec(vars, expression.NewSchema(payload), 1, tableInfo, []*expression.Column{payload}, 0)
	reader.SetEvalContext(sctx.GetExprCtx().GetEvalCtx())
	reader.SetResidualConditions([]expression.Expression{condition})
	reader.acceptedProjection = []int{1}
	batch := &external.ColumnarBatch{RowCount: 5, Projection: []int{1}, Columns: [][]types.Datum{{
		types.NewIntDatum(1), types.NewIntDatum(3), types.NewIntDatum(4), types.NewIntDatum(2), types.NewIntDatum(8),
	}}}
	optimized, err := reader.applyColumnarResidual(context.Background(), batch)
	require.NoError(t, err)
	require.True(t, optimized)
	require.Equal(t, 3, batch.RowCount)
	require.Equal(t, []int64{3, 4, 8}, []int64{batch.Columns[0][0].GetInt64(), batch.Columns[0][1].GetInt64(), batch.Columns[0][2].GetInt64()})
}

func TestExternalTableReaderExecCanSkipIdenticalSelection(t *testing.T) {
	sctx := mock.NewContext()
	column := &expression.Column{ID: 11, Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	constant := &expression.Constant{Value: types.NewIntDatum(3), RetType: types.NewFieldType(mysql.TypeLonglong)}
	condition := expression.NewFunctionInternal(sctx, ast.GE, types.NewFieldType(mysql.TypeTiny), column, constant)
	reader := newExternalTableReaderExec(sctx.GetSessionVars(), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	reader.SetEvalContext(sctx.GetExprCtx().GetEvalCtx())
	reader.SetResidualConditions([]expression.Expression{condition})
	require.True(t, reader.CanSkipSelection([]expression.Expression{condition}))
	require.False(t, reader.CanSkipSelection(nil))
	other := expression.NewFunctionInternal(sctx, ast.GT, types.NewFieldType(mysql.TypeTiny), column, constant)
	require.False(t, reader.CanSkipSelection([]expression.Expression{other}))
}

type executorColumnarSumReader struct{ emitted bool }

func (r *executorColumnarSumReader) Open(context.Context) error { return nil }
func (r *executorColumnarSumReader) Next(context.Context) (external.ExternalBatch, error) {
	if r.emitted {
		return external.ExternalBatch{}, io.EOF
	}
	r.emitted = true
	return external.ExternalBatch{Columnar: &external.ColumnarBatch{
		RowCount: 3, Columns: [][]types.Datum{{types.NewIntDatum(1), types.NewIntDatum(2), types.NewIntDatum(3)}},
	}}, nil
}
func (r *executorColumnarSumReader) Close() error { return nil }

type executorFilteredColumnarSumReader struct{ emitted bool }

func (r *executorFilteredColumnarSumReader) Open(context.Context) error { return nil }
func (r *executorFilteredColumnarSumReader) Next(context.Context) (external.ExternalBatch, error) {
	if r.emitted {
		return external.ExternalBatch{}, io.EOF
	}
	r.emitted = true
	return external.ExternalBatch{Columnar: &external.ColumnarBatch{
		// The residual filter compacts the first three values in place but the
		// backing slice retains stale tail values. The SUM path must only scan
		// ColumnarBatch.RowCount after compaction.
		RowCount: 5, Projection: []int{0}, Columns: [][]types.Datum{{
			types.NewIntDatum(1), types.NewIntDatum(3), types.NewIntDatum(4), types.NewIntDatum(2), types.NewIntDatum(8),
		}},
	}}, nil
}
func (r *executorFilteredColumnarSumReader) Close() error { return nil }

type executorEmptyReader struct{}

func (r *executorEmptyReader) Open(context.Context) error { return nil }
func (r *executorEmptyReader) Next(context.Context) (external.ExternalBatch, error) {
	return external.ExternalBatch{}, io.EOF
}
func (r *executorEmptyReader) Close() error { return nil }

type executorMetadataCountReader struct {
	count int64
}

func (r *executorMetadataCountReader) Open(context.Context) error { return nil }
func (r *executorMetadataCountReader) Next(context.Context) (external.ExternalBatch, error) {
	return external.ExternalBatch{}, io.EOF
}
func (r *executorMetadataCountReader) Close() error                    { return nil }
func (r *executorMetadataCountReader) MetadataRowCount() (int64, bool) { return r.count, true }

func TestExternalTableReaderExecColumnarSumFastPath(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	exec.SetColumnarSumColumn(0)
	exec.reader = &executorColumnarSumReader{}
	req := chunk.New([]*types.FieldType{column.RetType}, 2, 2)
	require.NoError(t, exec.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, int64(6), req.GetRow(0).GetInt64(0))
	req.Reset()
	require.NoError(t, exec.Next(context.Background(), req))
	require.Zero(t, req.NumRows())
}

func TestExternalTableReaderExecColumnarSumFastPathHonorsResidualRowCount(t *testing.T) {
	sctx := mock.NewContext()
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	constant := &expression.Constant{Value: types.NewIntDatum(3), RetType: types.NewFieldType(mysql.TypeLonglong)}
	condition := expression.NewFunctionInternal(sctx, ast.GE, types.NewFieldType(mysql.TypeTiny), column, constant)
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	exec.SetEvalContext(sctx.GetExprCtx().GetEvalCtx())
	exec.SetResidualConditions([]expression.Expression{condition})
	exec.SetColumnarSumColumn(0)
	exec.reader = &executorFilteredColumnarSumReader{}
	req := chunk.New([]*types.FieldType{column.RetType}, 2, 2)
	require.NoError(t, exec.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, int64(15), req.GetRow(0).GetInt64(0))
}

func TestExternalTableReaderExecColumnarCountFastPath(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	require.True(t, exec.EnableColumnarCount())
	exec.reader = &executorColumnarSumReader{}
	req := chunk.New([]*types.FieldType{column.RetType}, 2, 2)
	require.NoError(t, exec.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, int64(3), req.GetRow(0).GetInt64(0))
}

func TestExternalTableReaderExecColumnarCountFastPathEmpty(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	require.True(t, exec.EnableColumnarCount())
	exec.reader = &executorEmptyReader{}
	req := chunk.New([]*types.FieldType{column.RetType}, 2, 2)
	require.NoError(t, exec.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Zero(t, req.GetRow(0).GetInt64(0))
}

func TestExternalTableReaderExecMetadataCountFastPath(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	require.True(t, exec.EnableMetadataCount())
	exec.reader = &executorMetadataCountReader{count: 10000005}
	req := chunk.New([]*types.FieldType{column.RetType}, 2, 2)
	require.NoError(t, exec.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, int64(10000005), req.GetRow(0).GetInt64(0))
}

func TestColumnarSumSourceColumnAcceptsIntegerCast(t *testing.T) {
	sctx := mock.NewContext()
	column := &expression.Column{Index: 2, RetType: types.NewFieldType(mysql.TypeLonglong)}
	cast, err := expression.NewFunction(sctx.GetExprCtx(), ast.Cast, types.NewFieldType(mysql.TypeNewDecimal), column)
	require.NoError(t, err)
	source, ok := columnarSumSourceColumn(cast)
	require.True(t, ok)
	require.Equal(t, column, source)
}

func TestExternalTableReaderExecDoesNotReopenAfterTerminalEOF(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	const tableID = int64(1002)
	external.RegisterProvider(tableID, executorParallelProvider{})
	t.Cleanup(func() { external.UnregisterProvider(tableID) })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "executor-parallel",
	})
	require.NoError(t, err)
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec, err := newExternalTableReaderExecFromPlan(variable.NewSessionVars(nil), expression.NewSchema(column), 1,
		&model.TableInfo{ID: tableID, ExternalConnector: "executor-parallel"}, []*expression.Column{column}, 0, &objectContext)
	require.NoError(t, err)
	require.NoError(t, exec.Open(context.Background()))
	defer func() { require.NoError(t, exec.Close()) }()

	req := chunk.New([]*types.FieldType{column.RetType}, 1, 1)
	require.NoError(t, exec.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	req.Reset()
	require.NoError(t, exec.Next(context.Background(), req))
	require.Zero(t, req.NumRows(), "terminal EOF must return an empty chunk without reopening the reader")
}

func TestExternalTableReaderExecKeepsPinnedSnapshotWhenProviderChanges(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	provider := &changingSnapshotProvider{}
	provider.current.Store(101)
	external.RegisterConnector("executor-changing-snapshot", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return provider, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("executor-changing-snapshot") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "executor-changing-snapshot",
	})
	require.NoError(t, err)
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec, err := newExternalTableReaderExecFromPlan(variable.NewSessionVars(nil), expression.NewSchema(column), 1,
		&model.TableInfo{ID: 1003, ExternalConnector: "executor-changing-snapshot"}, []*expression.Column{column}, 0, &objectContext)
	require.NoError(t, err)
	require.NoError(t, exec.openReader(context.Background()))
	provider.current.Store(202) // a remote refresh after planning must not affect this statement
	batch, err := exec.reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(101), batch.Rows[0][0].GetInt64())
	require.Equal(t, int64(101), provider.planned.Load())
	require.NoError(t, exec.Close())
}

type executorPinnedProvider struct{}

func (executorPinnedProvider) NewReader(ctx context.Context, _ *model.TableInfo) (external.BatchReader, error) {
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(0)}}}}}.NewReader(ctx, nil)
}

func (executorPinnedProvider) NewReaderWithContext(ctx context.Context, objectContext external.ExternalObjectContext) (external.BatchReader, error) {
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(objectContext.SnapshotID)}}}}}.NewReader(ctx, nil)
}

type executorParallelProvider struct{}

type changingSnapshotProvider struct {
	current atomic.Int64
	planned atomic.Int64
}

func (p *changingSnapshotProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return nil, errors.New("legacy reader should not be selected")
}

func (p *changingSnapshotProvider) PlanParallelScan(context.Context, external.ExternalObjectContext) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error) {
	snapshotID := p.current.Load()
	p.planned.Store(snapshotID)
	snapshotText := strconv.FormatInt(snapshotID, 10)
	identity := externalscan.SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "orders"}
	snapshot := externalscan.PinnedSnapshotContext{SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-v1", SnapshotID: snapshotText, ManifestList: "manifest-" + snapshotText}
	split := externalscan.ScanSplit{ContractVersion: externalscan.CurrentContractVersion, SplitID: "split-1",
		SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-v1", SnapshotID: snapshotText, ManifestList: "manifest-" + snapshotText,
		Range: externalscan.FileRange{Path: "file.parquet"}, AuthorizationRef: "catalog-context", ResultOwner: "split-1"}
	return snapshot, []externalscan.ScanSplit{split}, changingSnapshotFactory{snapshotID: snapshotText}, nil
}

type changingSnapshotFactory struct{ snapshotID string }

func (f changingSnapshotFactory) NewSplitReader(context.Context, externalscan.ScanSplit) (externalscan.SplitReader, error) {
	return &changingSnapshotReader{snapshotID: f.snapshotID}, nil
}

type changingSnapshotReader struct {
	snapshotID string
	done       bool
}

func (r *changingSnapshotReader) Open(context.Context, externalscan.ScanSplit) error { return nil }
func (r *changingSnapshotReader) Next(context.Context) (externalscan.ExternalBatch, error) {
	if r.done {
		return externalscan.ExternalBatch{}, io.EOF
	}
	r.done = true
	snapshotID, err := strconv.ParseInt(r.snapshotID, 10, 64)
	if err != nil {
		return externalscan.ExternalBatch{}, err
	}
	return externalscan.ExternalBatch{SplitID: "split-1", SnapshotID: r.snapshotID, Rows: [][]types.Datum{{types.NewIntDatum(snapshotID)}}}, nil
}
func (*changingSnapshotReader) Close() error { return nil }

func (executorParallelProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return nil, errors.New("legacy reader should not be selected")
}

func (executorParallelProvider) PlanParallelScan(context.Context, external.ExternalObjectContext) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error) {
	identity := externalscan.SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "orders"}
	split := externalscan.ScanSplit{ContractVersion: externalscan.CurrentContractVersion, SplitID: "split-1",
		SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-v1", SnapshotID: "101", ManifestList: "manifest-101",
		Range: externalscan.FileRange{Path: "file.parquet"}, AuthorizationRef: "catalog-context", ResultOwner: "split-1"}
	snapshot := externalscan.PinnedSnapshotContext{SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-v1", SnapshotID: "101", ManifestList: "manifest-101"}
	return snapshot, []externalscan.ScanSplit{split}, executorParallelFactory{}, nil
}

type executorParallelFactory struct{}

func (executorParallelFactory) NewSplitReader(context.Context, externalscan.ScanSplit) (externalscan.SplitReader, error) {
	return &executorParallelSplitReader{}, nil
}

type executorParallelSplitReader struct{ done bool }

func (r *executorParallelSplitReader) Open(context.Context, externalscan.ScanSplit) error { return nil }
func (r *executorParallelSplitReader) Next(context.Context) (externalscan.ExternalBatch, error) {
	if r.done {
		return externalscan.ExternalBatch{}, io.EOF
	}
	r.done = true
	return externalscan.ExternalBatch{SplitID: "split-1", SnapshotID: "101", Rows: [][]types.Datum{{types.NewIntDatum(7)}}}, nil
}
func (r *executorParallelSplitReader) Close() error { return nil }

func TestExternalTableReaderExecNegotiatesPushdownFromPinnedPlan(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	provider := &executorPushdownProvider{}
	external.RegisterConnector("executor-pushdown", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return provider, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("executor-pushdown") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "executor-pushdown",
	})
	require.NoError(t, err)
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	exec, err := newExternalTableReaderExecFromPlan(variable.NewSessionVars(nil), expression.NewSchema(column), 1,
		&model.TableInfo{ID: 1004, ExternalConnector: "executor-pushdown"}, []*expression.Column{column}, 0, &objectContext)
	require.NoError(t, err)
	exec.SetPushdownFilter("id = 1 AND unsupported_fn(id)")
	require.True(t, exec.SetExternalLimit(0, 100))
	require.NoError(t, exec.openReader(context.Background()))
	require.Equal(t, "id = 1", provider.request.AcceptedFilter)
	require.Equal(t, "unsupported_fn(id)", provider.request.ResidualFilter)
	require.Zero(t, provider.request.Limit)
	exec.publishPushdownDiagnostic()
	require.Equal(t, []string{"projection", "filter"}, exec.diagnostic.Pushdown.RequestedOperations)
	require.Equal(t, []string{"projection", "filter"}, exec.diagnostic.Pushdown.AcceptedOperations)
	require.NoError(t, exec.Close())

	// Even a fully accepted filter can be used for metadata pruning only.
	exec.SetPushdownFilter("id = 1")
	require.NoError(t, exec.openReader(context.Background()))
	require.Equal(t, "id = 1", provider.request.AcceptedFilter)
	require.Zero(t, provider.request.Limit)
	require.NoError(t, exec.Close())

	// A non-serializable residual must also prevent source truncation.
	exec.SetPushdownFilter("")
	exec.SetResidualConditions([]expression.Expression{column})
	require.NoError(t, exec.openReader(context.Background()))
	require.Zero(t, provider.request.Limit)
	require.NoError(t, exec.Close())

	exec.SetResidualConditions(nil)
	require.NoError(t, exec.openReader(context.Background()))
	require.Equal(t, int64(100), provider.request.Limit)
	require.NoError(t, exec.Close())

	exec.SetPushdownFilter("unsupported_fn(id)")
	require.NoError(t, exec.openReader(context.Background()))
	require.Empty(t, provider.request.AcceptedFilter)
	require.Equal(t, "unsupported_fn(id)", provider.request.ResidualFilter)
	require.NoError(t, exec.Close())
}

type executorPushdownProvider struct{ request external.NegotiatedPushdown }

func (p *executorPushdownProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return external.MockProvider{}.NewReader(context.Background(), nil)
}

func (p *executorPushdownProvider) Capabilities(context.Context, external.ExternalObjectContext) (external.CapabilitySet, error) {
	return external.CapabilitySet{Bits: external.CapabilityProjection | external.CapabilityFilter | external.CapabilityLimit, FilterOperations: []external.FilterOperation{external.FilterEqual}}, nil
}

func (p *executorPushdownProvider) NewReaderWithPushdown(_ context.Context, _ external.ExternalObjectContext, request external.NegotiatedPushdown) (external.BatchReader, error) {
	p.request = request
	return external.MockProvider{}.NewReader(context.Background(), nil)
}

func TestExternalTableReaderExecEvaluatesCompleteResidualWithNullSemantics(t *testing.T) {
	sctx := mock.NewContext()
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	condition, err := expression.NewFunction(sctx.GetExprCtx(), ast.EQ, types.NewFieldType(mysql.TypeLonglong), column, &expression.Constant{
		Value: types.NewIntDatum(1), RetType: types.NewFieldType(mysql.TypeLonglong),
	})
	require.NoError(t, err)
	exec := newExternalTableReaderExec(sctx.GetSessionVars(), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	exec.SetEvalContext(sctx.GetExprCtx().GetEvalCtx())
	exec.SetResidualConditions([]expression.Expression{condition})
	rows, err := exec.applyResidualConditions(context.Background(), [][]types.Datum{{types.NewIntDatum(1)}, {types.NewIntDatum(2)}, {types.NewDatum(nil)}})
	require.NoError(t, err)
	require.Equal(t, [][]types.Datum{{types.NewIntDatum(1)}}, rows)
}
