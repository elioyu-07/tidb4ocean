// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestReadFooterUsesTailAndMetadataRanges(t *testing.T) {
	object := make([]byte, 4+3+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:7], "meta")
	binary.LittleEndian.PutUint32(object[7:11], 3)
	copy(object[11:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	footer, err := ReadFooter(context.Background(), store, "orders.parquet", 0)
	require.NoError(t, err)
	require.Equal(t, int64(4), footer.MetadataOffset)
	require.Equal(t, []byte("meta"[:3]), footer.Metadata)
	require.Equal(t, []rangeCall{{offset: 7, length: 8}, {offset: 4, length: 3}}, store.ranges)
}

func TestReaderRetriesTransientReadsAndHasDeterministicLifecycle(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}, transient: 1}
	decoder := fakeDecoder{batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(1)}}}}}
	reader := NewReader(store, []string{"orders.parquet"}, []int{0}, decoder, 2)
	require.NoError(t, reader.Open(context.Background()))
	// Opening a reader is lightweight; object ranges and row metrics begin
	// only when the first batch is requested.
	require.Empty(t, store.ranges)
	require.Equal(t, int64(0), reader.ScanMetrics().ReadFiles)
	require.Equal(t, int64(0), reader.ScanMetrics().Rows)
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), batch.Rows[0][0].GetInt64())
	metrics := reader.ScanMetrics()
	require.Equal(t, int64(1), metrics.SelectedFiles)
	require.Equal(t, int64(1), metrics.ReadFiles)
	require.Equal(t, int64(1), metrics.Rows)
	require.Greater(t, metrics.Bytes, int64(0))
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, reader.Close())
}

func TestReaderLoadsFilesIncrementally(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"first.parquet": object, "second.parquet": object}}
	decoder := fakeDecoder{batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(1)}}}}}
	reader := NewReader(store, []string{"first.parquet", "second.parquet"}, nil, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	_, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), reader.ScanMetrics().ReadFiles)
	require.Len(t, store.ranges, 2)
}

func TestReaderPlainScanReturnsDecoderBatchWithoutCopy(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	rows := [][]types.Datum{{types.NewIntDatum(1)}}
	decoder := fakeDecoder{batches: []external.ExternalBatch{{Rows: rows}}}
	reader := NewReader(store, []string{"orders.parquet"}, nil, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Same(t, &rows[0][0], &batch.Rows[0][0])
}

type columnarDecoder struct{}

func (columnarDecoder) Decode(context.Context, string, Footer, []int) ([]external.ExternalBatch, error) {
	return []external.ExternalBatch{{Columnar: &external.ColumnarBatch{
		RowCount: 1, Columns: [][]types.Datum{{types.NewIntDatum(7)}}, Bytes: 8,
	}, Bytes: 8}}, nil
}

func TestReaderCanPreserveColumnarBatchForColumnarConsumer(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{PreserveColumnar: true}, columnarDecoder{}, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Nil(t, batch.Rows)
	require.NotNil(t, batch.Columnar)
	require.Equal(t, int64(1), reader.ScanMetrics().Rows)
	require.NoError(t, reader.Close())
}

type rowGroupRecordingDecoder struct {
	groups        []int
	limit         int64
	rowGroupLimit int64
	batch         external.ExternalBatch
}

func (d *rowGroupRecordingDecoder) Decode(context.Context, string, Footer, []int) ([]external.ExternalBatch, error) {
	return []external.ExternalBatch{d.batch}, nil
}

func (d *rowGroupRecordingDecoder) DecodeRowGroups(_ context.Context, _ string, _ Footer, _ []int, groups []int) ([]external.ExternalBatch, error) {
	d.groups = append([]int(nil), groups...)
	return []external.ExternalBatch{d.batch}, nil
}

func (d *rowGroupRecordingDecoder) DecodeWithLimit(_ context.Context, _ string, _ Footer, _ []int, limit int64) ([]external.ExternalBatch, error) {
	d.limit = limit
	return []external.ExternalBatch{d.batch}, nil
}

func (d *rowGroupRecordingDecoder) DecodeRowGroupsWithLimit(_ context.Context, _ string, _ Footer, _ []int, groups []int, limit int64) ([]external.ExternalBatch, error) {
	d.groups = append([]int(nil), groups...)
	d.rowGroupLimit = limit
	return []external.ExternalBatch{d.batch}, nil
}

func TestReaderPassesSelectedRowGroupsToDecoder(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": data}}
	decoder := &rowGroupRecordingDecoder{batch: external.ExternalBatch{Rows: [][]types.Datum{{types.NewIntDatum(1)}}}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{
		RowGroupPredicates: []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(1)}},
	}, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	_, err = reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, []int{0}, decoder.groups)
}

func TestReaderAppliesBoundedJoinKeyCollection(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": data}}
	rows := [][]types.Datum{
		{types.NewIntDatum(1)}, {types.NewIntDatum(2)}, {types.NewDatum(nil)},
	}
	baselineDecoder := &rowGroupRecordingDecoder{batch: external.ExternalBatch{Rows: rows}}
	baseline := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{}, baselineDecoder, 0)
	require.NoError(t, baseline.Open(context.Background()))
	_, err = baseline.Next(context.Background())
	require.NoError(t, err)
	baselineMetrics := baseline.ScanMetrics()

	decoder := &rowGroupRecordingDecoder{batch: external.ExternalBatch{Rows: rows}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{
		CollectionColumn: 0,
		CollectionKeys:   map[int64]struct{}{2: {}},
	}, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.Equal(t, int64(2), batch.Rows[0][0].GetInt64())
	filteredMetrics := reader.ScanMetrics()
	require.Equal(t, "join_key_collection", filteredMetrics.PushedDown)
	require.True(t, external.JoinKeyPushdownMeetsThreshold(baselineMetrics.Rows, baselineMetrics.Bytes, filteredMetrics.Rows, filteredMetrics.Bytes))
}

func TestPruneRowGroupsAppliesJoinKeyCollectionBounds(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(0), Max: int64(9)}}},
		{Index: 1, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(20), Max: int64(29)}}},
	}
	selected, decisions := PruneRowGroups(groups, []MetadataPredicate{{Column: 0, Operation: PredicateIn, Value: []int64{25}}})
	require.Equal(t, []int{1}, selected)
	require.Equal(t, rowGroupPruned, decisions[0].Decision)
}

func TestPruneRowGroupsAppliesAdaptiveRangeBounds(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(0), Max: int64(99)}}},
		{Index: 1, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(200), Max: int64(299)}}},
	}
	predicates := []MetadataPredicate{
		{Column: 0, Operation: PredicateGreaterEqual, Value: int64(100)},
		{Column: 0, Operation: PredicateLessEqual, Value: int64(199)},
	}
	selected, decisions := PruneRowGroups(groups, predicates)
	require.Empty(t, selected)
	require.Equal(t, rowGroupPruned, decisions[0].Decision)
	require.Equal(t, rowGroupPruned, decisions[1].Decision)
}

func TestPruneRowGroupsAppliesMultipleAdaptiveRanges(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(0), Max: int64(9)}}},
		{Index: 1, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(100), Max: int64(109)}}},
		{Index: 2, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(200), Max: int64(209)}}},
	}
	predicates := []MetadataPredicate{{Column: 0, Operation: PredicateRange, Value: []external.DynamicFilterInterval{{Min: 5, Max: 7}, {Min: 105, Max: 106}}}}
	selected, decisions := PruneRowGroups(groups, predicates)
	require.Equal(t, []int{0, 1}, selected)
	require.Equal(t, rowGroupPruned, decisions[2].Decision)
}

func TestPruneRowGroupsRetainsMalformedAndUnsupportedRangeStatistics(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(9), Max: int64(0)}}},
		{Index: 1, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: "a", Max: "z"}}},
	}
	predicates := []MetadataPredicate{{Column: 0, Operation: PredicateRange, Value: []external.DynamicFilterInterval{{Min: 1, Max: 2}}}}
	selected, decisions := PruneRowGroups(groups, predicates)
	require.Equal(t, []int{0, 1}, selected)
	require.Equal(t, rowGroupRetainedUncertain, decisions[0].Decision)
	require.Equal(t, rowGroupRetainedUncertain, decisions[1].Decision)
}

func TestPruneRowGroupsBoundedMatchesSerialOrder(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 2, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(20), Max: int64(29)}}},
		{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(0), Max: int64(9)}}},
		{Index: 1, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: int64(10), Max: int64(19)}}},
	}
	predicates := []MetadataPredicate{{Column: 0, Operation: PredicateGreaterEqual, Value: int64(15)}}
	serialSelected, serialDecisions := PruneRowGroups(groups, predicates)
	parallelSelected, parallelDecisions, err := PruneRowGroupsBounded(context.Background(), groups, predicates, MetadataPruneOptions{Workers: 3, Threshold: 1})
	require.NoError(t, err)
	require.Equal(t, serialSelected, parallelSelected)
	require.Equal(t, serialDecisions, parallelDecisions)
}

func TestPruneRowGroupsBoundedCancellation(t *testing.T) {
	groups := []RowGroupMetadata{{Index: 0, NumRows: 1, Columns: map[int]RowGroupColumnMetadata{}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := PruneRowGroupsBounded(ctx, groups, nil, MetadataPruneOptions{Workers: 2, Threshold: 1})
	require.ErrorIs(t, err, context.Canceled)
}

func TestPruneRowGroupsBoundedReleasesBudgetPermits(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 1, Columns: map[int]RowGroupColumnMetadata{}},
		{Index: 1, NumRows: 1, Columns: map[int]RowGroupColumnMetadata{}},
	}
	budget := externalscan.NewBudgetPair(externalscan.Limits{Readers: 1, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1}, externalscan.Limits{Readers: 1, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1})
	_, _, err := PruneRowGroupsBounded(context.Background(), groups, nil, MetadataPruneOptions{Workers: 2, Threshold: 1, Budget: budget})
	require.NoError(t, err)
	require.Equal(t, int64(0), budget.Used(externalscan.ResourceReaders))
}

func TestReaderPassesLimitToDecoder(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	decoder := &rowGroupRecordingDecoder{batch: external.ExternalBatch{Rows: [][]types.Datum{{types.NewIntDatum(1)}, {types.NewIntDatum(2)}}}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{Limit: 1}, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), decoder.limit)
	require.Len(t, batch.Rows, 1)
}

func TestReaderLimitDoesNotOpenLaterFiles(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"first.parquet": object, "second.parquet": object}}
	decoder := &rowGroupRecordingDecoder{batch: external.ExternalBatch{Rows: [][]types.Datum{{types.NewIntDatum(1)}, {types.NewIntDatum(2)}}}}
	reader := NewReaderWithPushdown(store, []string{"first.parquet", "second.parquet"}, PushdownOptions{Limit: 1}, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	_, err := reader.Next(context.Background())
	require.NoError(t, err)
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	require.Len(t, store.ranges, 2)
}

func TestReaderCancellationAndPermanentFailure(t *testing.T) {
	store := &memoryStore{objects: map[string][]byte{"bad": []byte("bad")}}
	reader := NewReader(store, []string{"bad"}, nil, fakeDecoder{}, 1)
	require.NoError(t, reader.Open(context.Background()))
	_, err := reader.Next(context.Background())
	require.ErrorIs(t, err, ErrInvalidFooter)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = ReadFooter(ctx, store, "bad", 1)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, ErrInvalidFooter, externalscan.ErrMetadataCorrupt)
}

func TestInspectRowGroupsRejectsCorruptMetadata(t *testing.T) {
	_, err := InspectRowGroups(context.Background(), Footer{Metadata: []byte("corrupt")})
	require.Error(t, err)
	require.ErrorIs(t, err, externalscan.ErrMetadataCorrupt)
}

func TestReadFooterClassifiesTransientRetryExhaustion(t *testing.T) {
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": []byte("ignored")}, transient: 3}
	_, err := ReadFooter(context.Background(), store, "orders.parquet", 1)
	require.ErrorIs(t, err, ErrObjectRead)
	require.ErrorIs(t, err, ErrTransient)
}

func TestReadFooterUsesContextRemoteRequestBudget(t *testing.T) {
	object := make([]byte, 4+3+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:7], "meta")
	binary.LittleEndian.PutUint32(object[7:11], 3)
	copy(object[11:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	budget := externalscan.NewBudgetPair(
		externalscan.Limits{Readers: 1, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1},
		externalscan.Limits{Readers: 1, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1},
	)
	ctx := externalscan.WithBudget(context.Background(), budget)
	_, err := ReadFooter(ctx, store, "orders.parquet", 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), store.maxRemote)
	require.Equal(t, int64(0), budget.Used(externalscan.ResourceRemoteRequests))
}

type fakeDecoder struct{ batches []external.ExternalBatch }

func (d fakeDecoder) Decode(context.Context, string, Footer, []int) ([]external.ExternalBatch, error) {
	return d.batches, nil
}

type rangeCall struct{ offset, length int64 }
type memoryStore struct {
	objects   map[string][]byte
	ranges    []rangeCall
	transient int
	maxRemote int64
}

func (s *memoryStore) Size(ctx context.Context, key string) (int64, error) {
	s.observeRemote(ctx)
	if s.transient > 0 {
		s.transient--
		return 0, ErrTransient
	}
	value, ok := s.objects[key]
	if !ok {
		return 0, errors.New("missing object")
	}
	return int64(len(value)), nil
}

func (s *memoryStore) ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	s.observeRemote(ctx)
	if s.transient > 0 {
		s.transient--
		return nil, ErrTransient
	}
	value, ok := s.objects[key]
	if !ok {
		return nil, errors.New("missing object")
	}
	s.ranges = append(s.ranges, rangeCall{offset: offset, length: length})
	return value[offset : offset+length], nil
}

func (s *memoryStore) observeRemote(ctx context.Context) {
	if budget, ok := externalscan.BudgetFromContext(ctx); ok && budget.Used(externalscan.ResourceRemoteRequests) > s.maxRemote {
		s.maxRemote = budget.Used(externalscan.ResourceRemoteRequests)
	}
}

func TestReaderAppliesApprovedFilterAndLimit(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	decoder := fakeDecoder{batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(1)}, {types.NewIntDatum(2)}, {types.NewIntDatum(3)}}}}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{
		Projection: []int{0},
		Filter:     func(row []types.Datum) (bool, error) { return row[0].GetInt64() >= 2, nil },
		Limit:      1,
	}, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(2), batch.Rows[0][0].GetInt64())
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, int64(1), reader.ScanMetrics().Rows)
}

type testBloom map[any]bool

func (b testBloom) MayContain(value any) bool { return b[value] }

func TestPruneRowGroupsUsesMinMaxDictionaryBloomAndRetainsUncertain(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
			0: {HasMinMax: true, Min: int64(1), Max: int64(20), HasNulls: true, NullCount: 0},
		}},
		{Index: 1, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
			0: {HasMinMax: true, Min: int64(20), Max: int64(29), Dictionary: []any{int64(20), int64(29)}, Bloom: testBloom{int64(20): true}},
		}},
		{Index: 2, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
			0: {Pages: []PageMetadata{{HasMinMax: true, Min: int64(30), Max: int64(39)}}},
		}},
		{Index: 3, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{}},
	}
	selected, decisions := PruneRowGroups(groups, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(15)}})
	require.Equal(t, []int{0, 3}, selected)
	require.Equal(t, rowGroupPruned, decisions[1].Decision)
	require.Equal(t, "dictionary", decisions[1].Source)
	require.Equal(t, rowGroupRetainedUncertain, decisions[3].Decision)

	selected, decisions = PruneRowGroups([]RowGroupMetadata{{Index: 4, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
		0: {Bloom: testBloom{int64(20): false, int64(21): false}},
	}}}, []MetadataPredicate{{Column: 0, Operation: PredicateIn, Value: []int64{20, 21}}})
	require.Empty(t, selected)
	require.Equal(t, "bloom", decisions[0].Source)
}

func TestOptionalIndexLoadGatePrefersFooterCandidates(t *testing.T) {
	predicate := []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(7)}}
	require.True(t, shouldLoadOptionalIndexes(15, 1, predicate))
	require.True(t, shouldLoadOptionalIndexes(1, 1, predicate))
	require.True(t, shouldLoadOptionalIndexes(10, 5, predicate))
	require.False(t, shouldLoadOptionalIndexes(15, 14, predicate))
	require.False(t, shouldLoadOptionalIndexes(15, 0, predicate))
	require.False(t, shouldLoadOptionalIndexes(15, 1, nil))
}

func TestPredicateColumnsAreUniqueAndStable(t *testing.T) {
	columns := predicateColumns([]MetadataPredicate{{Column: 2}, {Column: 1}, {Column: 2}, {Column: 0}})
	require.Equal(t, []int{2, 1, 0}, columns)
}

func TestPruneRowGroupsHonorsNullSemanticsAndPageIndex(t *testing.T) {
	groups := []RowGroupMetadata{
		{Index: 0, NumRows: 5, Columns: map[int]RowGroupColumnMetadata{
			0: {HasNulls: true, NullCount: 0},
		}},
		{Index: 1, NumRows: 5, Columns: map[int]RowGroupColumnMetadata{
			0: {HasNulls: true, NullCount: 5},
		}},
		{Index: 2, NumRows: 5, Columns: map[int]RowGroupColumnMetadata{
			0: {Pages: []PageMetadata{{HasMinMax: true, Min: int64(1), Max: int64(3)}, {HasMinMax: true, Min: int64(8), Max: int64(9)}}},
		}},
	}
	selected, decisions := PruneRowGroups(groups, []MetadataPredicate{{Column: 0, Operation: PredicateIsNull}})
	require.Equal(t, []int{1, 2}, selected)
	require.Equal(t, rowGroupPruned, decisions[0].Decision)

	selected, decisions = PruneRowGroups(groups[2:], []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}})
	require.Empty(t, selected)
	require.Equal(t, rowGroupPruned, decisions[0].Decision)
}

func TestSelectPageRangesForReaderCountsFullyPrunedPages(t *testing.T) {
	groups := []RowGroupMetadata{{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
		0: {Pages: []PageMetadata{{PageOrdinal: 0, FirstRow: 0, CompressedOffset: 100, CompressedSize: 10, HasMinMax: true, Min: int64(0), Max: int64(1)}}},
	}}}
	ranges, selected, pruned, uncertain := selectPageRangesForReader(groups, []int{0}, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}}, "snapshot")
	require.Empty(t, ranges)
	require.Equal(t, int64(0), selected)
	require.Equal(t, int64(1), pruned)
	require.Equal(t, int64(0), uncertain)
}

func TestReaderCloseReleasesUndeliveredTypedBatches(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	first, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{1}, nil)}, nil, "snapshot", "schema")
	require.NoError(t, err)
	second, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{2}, nil)}, nil, "snapshot", "schema")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	reader := NewReader(store, []string{"orders.parquet"}, nil, fakeDecoder{batches: []external.ExternalBatch{{Columnar: first}, {Columnar: second}}}, 0)
	require.NoError(t, reader.Open(context.Background()))
	_, err = reader.Next(context.Background())
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.NoError(t, first.Validate()) // the returned batch remains caller-owned
	require.ErrorIs(t, second.Validate(), external.ErrColumnarReleased)
	first.Release()
}

func TestReaderResidualFilterErrorReleasesDecodedBatches(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	first, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{1}, nil)}, nil, "snapshot", "schema")
	require.NoError(t, err)
	second, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{2}, nil)}, nil, "snapshot", "schema")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{
		Filter: func([]types.Datum) (bool, error) { return false, errors.New("residual evaluation failed") },
	}, fakeDecoder{batches: []external.ExternalBatch{{Columnar: first}, {Columnar: second}}}, 0)
	require.NoError(t, reader.Open(context.Background()))
	_, err = reader.Next(context.Background())
	require.ErrorContains(t, err, "residual evaluation failed")
	require.ErrorIs(t, first.Validate(), external.ErrColumnarReleased)
	require.ErrorIs(t, second.Validate(), external.ErrColumnarReleased)
}

type pageRangeErrorDecoder struct{}

func (pageRangeErrorDecoder) Decode(context.Context, string, Footer, []int) ([]external.ExternalBatch, error) {
	return []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(5)}}}}, nil
}

func (pageRangeErrorDecoder) DecodePageRanges(context.Context, string, Footer, []int, []PageReadRange) ([]external.ExternalBatch, error) {
	return nil, ErrPageRangeUnsupported
}

func TestReaderFallsBackToRowGroupsAfterPageRangeError(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_multi_page.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	reader := NewReaderWithPushdown(store, []string{"indexed.parquet"}, PushdownOptions{
		Projection:         []int{0},
		RowGroupPredicates: []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}},
	}, pageRangeErrorDecoder{}, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(5), batch.Rows[0][0].GetInt64())
	require.Equal(t, int64(1), reader.ScanMetrics().Fallbacks["page_range_decoder_unsupported"])
}

func TestReaderBindsTypedBatchToPinnedSnapshotAndSchema(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	batch, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{7}, nil)}, nil, "", "")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{PreserveColumnar: true, SnapshotID: "snapshot-1", SchemaFingerprint: "schema-1"}, fakeDecoder{batches: []external.ExternalBatch{{Columnar: batch}}}, 0)
	require.NoError(t, reader.Open(context.Background()))
	got, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, "snapshot-1", got.Columnar.SnapshotID)
	require.Equal(t, "schema-1", got.Columnar.SchemaFingerprint)
	got.Columnar.Release()
	require.NoError(t, reader.Close())
}

func TestReaderCancellationStopsBeforeDeliveringTypedBatch(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	batch, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{7}, nil)}, nil, "snapshot", "schema")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{PreserveColumnar: true}, fakeDecoder{batches: []external.ExternalBatch{{Columnar: batch}}}, 0)
	require.NoError(t, reader.Open(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = reader.Next(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, reader.Close())
	// No decode happened, so ownership remains with the caller.
	require.NoError(t, batch.Validate())
	batch.Release()
}

func TestReaderAppliesColumnarPredicatesBeforeMaterialization(t *testing.T) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	batch, err := external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 2, 2, 4}, nil),
		external.NewStringColumnVector([]string{"wide-a", "wide-b", "wide-c", "wide-d"}, nil),
	}, []int{0, 1}, "snapshot-1", "schema-1")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"orders.parquet": object}}
	reader := NewReaderWithPushdown(store, []string{"orders.parquet"}, PushdownOptions{
		PreserveColumnar: true, SnapshotID: "snapshot-1", SchemaFingerprint: "schema-1",
		ColumnarPredicates: []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(2)}},
	}, fakeDecoder{batches: []external.ExternalBatch{{Columnar: batch}}}, 0)
	require.NoError(t, reader.Open(context.Background()))
	got, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.NotNil(t, got.Columnar)
	require.Equal(t, 2, got.Columnar.RowCount)
	require.Empty(t, got.Columnar.Columns)
	rows, err := got.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(2), rows[0][0].GetInt64())
	require.Equal(t, "wide-c", rows[1][1].GetString())
	diagnostic := reader.ScanDiagnostic()
	require.Equal(t, int64(1), diagnostic.Columnar.BatchCount)
	require.Equal(t, int64(4), diagnostic.Columnar.TypedVectorDecodeRows)
	require.Equal(t, int64(2), diagnostic.Columnar.LateMaterializationRows)
	require.InDelta(t, 0.5, diagnostic.Columnar.SelectionDensity, 0.0001)
	got.Release()
	require.NoError(t, reader.Close())
}
