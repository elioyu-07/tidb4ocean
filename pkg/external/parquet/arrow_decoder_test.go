// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	parquetformat "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestArrowDecoderMapsIcebergFieldIDsAcrossPhysicalReorder(t *testing.T) {
	mem := memory.DefaultAllocator
	// The file was written in v,id order, while the current Iceberg schema is
	// id,v. Names are deliberately not used for the mapping: field IDs 1 and 2
	// are the stable identity across a reorder.
	fileSchema := arrow.NewSchema([]arrow.Field{
		{Name: "v", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"2"})},
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"1"})},
	}, nil)
	vBuilder := array.NewInt64Builder(mem)
	vBuilder.AppendValues([]int64{111, 222}, nil)
	vValues := vBuilder.NewInt64Array()
	vBuilder.Release()
	defer vValues.Release()
	idBuilder := array.NewInt64Builder(mem)
	idBuilder.AppendValues([]int64{1, 2}, nil)
	idValues := idBuilder.NewInt64Array()
	idBuilder.Release()
	defer idValues.Release()
	record := array.NewRecord(fileSchema, []arrow.Array{vValues, idValues}, 2)
	defer record.Release()
	var object bytes.Buffer
	writer, err := pqarrow.NewFileWriter(fileSchema, &object, parquetformat.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	store := &memoryStore{objects: map[string][]byte{"reordered.parquet": object.Bytes()}}
	footer, err := ReadFooter(context.Background(), store, "reordered.parquet", 0)
	require.NoError(t, err)
	batches, err := (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDs(
		context.Background(), "reordered.parquet", footer, []int{0, 1}, nil, 0, []int{1, 2})
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, [][]types.Datum{{types.NewIntDatum(1), types.NewIntDatum(111)}, {types.NewIntDatum(2), types.NewIntDatum(222)}}, batches[0].Rows)

	// A field absent from an old file is nullable and must be materialized as
	// NULL, never filled from a same-name or ordinal neighbor.
	batches, err = (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDs(
		context.Background(), "reordered.parquet", footer, []int{0, 1, 2}, nil, 0, []int{1, 2, 3})
	require.NoError(t, err)
	require.Equal(t, [][]types.Datum{{types.NewIntDatum(1), types.NewIntDatum(111), types.NewDatum(nil)}, {types.NewIntDatum(2), types.NewIntDatum(222), types.NewDatum(nil)}}, batches[0].Rows)
}

func TestReaderRemapsRowGroupPredicatesThroughParquetFieldIDs(t *testing.T) {
	mem := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{{
		Name:     "id",
		Type:     arrow.PrimitiveTypes.Int64,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"1"}),
	}}, nil)
	builder := array.NewInt64Builder(mem)
	builder.AppendValues([]int64{1, 2}, nil)
	values := builder.NewInt64Array()
	builder.Release()
	defer values.Release()
	record := array.NewRecord(schema, []arrow.Array{values}, 2)
	defer record.Release()
	var object bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &object, parquetformat.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	store := &memoryStore{objects: map[string][]byte{"field-id.parquet": object.Bytes()}}
	footer, err := ReadFooter(context.Background(), store, "field-id.parquet", 0)
	require.NoError(t, err)
	mapped, err := remapRowGroupPredicates(footer, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(1)}}, []int{1})
	require.NoError(t, err)
	require.Equal(t, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(1)}}, mapped)
}

func TestArrowDecoderMapsMixedPhysicalLayoutsByFieldID(t *testing.T) {
	mem := memory.DefaultAllocator
	makeFile := func(t *testing.T, fields []arrow.Field, values []arrow.Array) []byte {
		t.Helper()
		schema := arrow.NewSchema(fields, nil)
		record := array.NewRecord(schema, values, int64(values[0].Len()))
		defer record.Release()
		var object bytes.Buffer
		writer, err := pqarrow.NewFileWriter(schema, &object, parquetformat.NewWriterProperties(), pqarrow.DefaultWriterProps())
		require.NoError(t, err)
		require.NoError(t, writer.Write(record))
		require.NoError(t, writer.Close())
		return object.Bytes()
	}
	field := func(name, id string) arrow.Field {
		return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{id})}
	}
	makeValues := func(first, second []int64) ([]arrow.Array, func()) {
		left := array.NewInt64Builder(mem)
		left.AppendValues(first, nil)
		leftValues := left.NewInt64Array()
		left.Release()
		right := array.NewInt64Builder(mem)
		right.AppendValues(second, nil)
		rightValues := right.NewInt64Array()
		right.Release()
		return []arrow.Array{leftValues, rightValues}, func() { leftValues.Release(); rightValues.Release() }
	}

	// File A is written as v,id; file B is written as id,v. Both must decode to
	// the same logical id,v rows when they share the pinned field IDs.
	valuesA, releaseA := makeValues([]int64{111, 222}, []int64{1, 2})
	defer releaseA()
	valuesB, releaseB := makeValues([]int64{3, 4}, []int64{333, 444})
	defer releaseB()
	store := &memoryStore{objects: map[string][]byte{
		"mixed-a.parquet": makeFile(t, []arrow.Field{field("v", "2"), field("id", "1")}, valuesA),
		"mixed-b.parquet": makeFile(t, []arrow.Field{field("id", "1"), field("v", "2")}, valuesB),
	}}
	for key, expected := range map[string][][]types.Datum{
		"mixed-a.parquet": {{types.NewIntDatum(1), types.NewIntDatum(111)}, {types.NewIntDatum(2), types.NewIntDatum(222)}},
		"mixed-b.parquet": {{types.NewIntDatum(3), types.NewIntDatum(333)}, {types.NewIntDatum(4), types.NewIntDatum(444)}},
	} {
		footer, err := ReadFooter(context.Background(), store, key, 0)
		require.NoError(t, err)
		batches, err := (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDs(context.Background(), key, footer, []int{0, 1}, nil, 0, []int{1, 2})
		require.NoError(t, err)
		require.Len(t, batches, 1)
		require.Equal(t, expected, batches[0].Rows)
	}
}

func TestArrowDecoderDoesNotReuseSameNameWithNewFieldID(t *testing.T) {
	mem := memory.DefaultAllocator
	fields := []arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"1"})},
		{Name: "v", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"3"})},
	}
	idBuilder := array.NewInt64Builder(mem)
	idBuilder.AppendValues([]int64{1, 2}, nil)
	idValues := idBuilder.NewInt64Array()
	idBuilder.Release()
	defer idValues.Release()
	vBuilder := array.NewInt64Builder(mem)
	vBuilder.AppendValues([]int64{999, 888}, nil)
	vValues := vBuilder.NewInt64Array()
	vBuilder.Release()
	defer vValues.Release()
	schema := arrow.NewSchema(fields, nil)
	record := array.NewRecord(schema, []arrow.Array{idValues, vValues}, 2)
	defer record.Release()
	var object bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &object, parquetformat.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	store := &memoryStore{objects: map[string][]byte{"reused.parquet": object.Bytes()}}
	footer, err := ReadFooter(context.Background(), store, "reused.parquet", 0)
	require.NoError(t, err)
	batches, err := (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDs(context.Background(), "reused.parquet", footer, []int{0, 1}, nil, 0, []int{1, 2})
	require.NoError(t, err)
	require.Equal(t, [][]types.Datum{{types.NewIntDatum(1), types.NewDatum(nil)}, {types.NewIntDatum(2), types.NewDatum(nil)}}, batches[0].Rows)
	_, err = (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDsRequired(context.Background(), "reused.parquet", footer, []int{0, 1}, nil, 0, []int{1, 2}, []bool{true, true})
	require.ErrorContains(t, err, "missing required field ID 2")
}

func TestArrowDecoderRejectsMissingIcebergFieldIDs(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"legacy.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "legacy.parquet", 0)
	require.NoError(t, err)
	_, err = (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDs(
		context.Background(), "legacy.parquet", footer, nil, nil, 0, []int{1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "field ID")
}

func TestArrowDecoderReadsRealParquetFixture(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"test.parquet": data}}
	foot, err := ReadFooter(context.Background(), store, "test.parquet", 0)
	require.NoError(t, err)
	batches, err := (ArrowDecoder{Store: store, BatchSize: 64}).Decode(context.Background(), "test.parquet", foot, nil)
	require.NoError(t, err)
	require.NotEmpty(t, batches)
	require.NotEmpty(t, batches[0].Rows)
	require.Greater(t, batches[0].Bytes, int64(0))
}

func TestArrowDecoderHonorsLimit(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := fixtureStore{data: data}
	foot, err := ReadFooter(context.Background(), store, "test.parquet", 0)
	require.NoError(t, err)
	batches, err := (ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithLimit(context.Background(), "test.parquet", foot, nil, 3)
	require.NoError(t, err)
	rows := 0
	for _, batch := range batches {
		rows += len(batch.Rows)
	}
	require.Equal(t, 3, rows)
}

func TestArrowDecoderOptionalColumnarBatchMatchesRows(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := fixtureStore{data: data}
	foot, err := ReadFooter(context.Background(), store, "test.parquet", 0)
	require.NoError(t, err)
	columnar, err := (ArrowDecoder{Store: store, BatchSize: 64, Columnar: true}).Decode(context.Background(), "test.parquet", foot, nil)
	require.NoError(t, err)
	require.NotEmpty(t, columnar)
	require.Nil(t, columnar[0].Rows)
	require.NotNil(t, columnar[0].Columnar)
	require.NotEmpty(t, columnar[0].Columnar.TypedColumns)
	require.Empty(t, columnar[0].Columnar.Columns)
	rows, err := columnar[0].MaterializeRows()
	require.NoError(t, err)
	require.Len(t, rows, columnar[0].Columnar.RowCount)
	require.NotEmpty(t, rows)
}

func TestArrowDecoderReadOptionsUseBoundedPageManager(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &countingPageStore{data: data, version: "v1"}
	foot, err := ReadFooter(context.Background(), store, "test.parquet", 0)
	require.NoError(t, err)
	stats := external.ScanMetrics{}
	decoder := ArrowDecoder{Store: store, BatchSize: 64, ReadOptions: ReadOptions{
		Enabled: true, PageSize: 64, MaxCoalesceBytes: 128, MaxPrefetchPages: 1,
	}, ReadStats: &stats}
	batches, err := decoder.Decode(context.Background(), "test.parquet", foot, nil)
	require.NoError(t, err)
	require.NotEmpty(t, batches)
	require.Greater(t, stats.RemoteRequests, int64(0))
	require.Greater(t, stats.RemoteBytes, int64(0))
}

func TestArrowDecoderRejectsInvalidPageRangeBeforeDecode(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := fixtureStore{data: data}
	foot, err := ReadFooter(context.Background(), store, "test.parquet", 0)
	require.NoError(t, err)
	_, err = (ArrowDecoder{Store: store, BatchSize: 64}).DecodePageRanges(context.Background(), "test.parquet", foot, nil, []PageReadRange{{Offset: -1, Length: 4, RowStart: 0, RowEnd: 1, RowGroup: 0, ColumnOrdinal: 0}})
	require.ErrorIs(t, err, ErrPageRangeUnsupported)
}

func TestArrowDecoderDirectReadsAcquireRemoteBudget(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"test.parquet": data}}
	foot, err := ReadFooter(context.Background(), store, "test.parquet", 0)
	require.NoError(t, err)
	budget := externalscan.NewBudgetPair(externalscan.Limits{RemoteRequests: 100}, externalscan.Limits{RemoteRequests: 100})
	ctx := externalscan.WithBudget(context.Background(), budget)
	_, err = (ArrowDecoder{Store: store, BatchSize: 64}).Decode(ctx, "test.parquet", foot, nil)
	require.NoError(t, err)
	require.Greater(t, store.maxRemote, int64(0))
}

func TestArrowDecoderPageRangesMatchCompleteReadForSparsePages(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_multi_page.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"multi.parquet": data}}
	foot, err := ReadFooter(context.Background(), store, "multi.parquet", 0)
	require.NoError(t, err)
	groups, err := InspectRowGroupsFromStore(context.Background(), store, "multi.parquet", foot, 0)
	require.NoError(t, err)
	ranges, _, err := SelectPageRanges(groups[0], []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}}, "snapshot")
	require.NoError(t, err)
	decoder := ArrowDecoder{Store: store, BatchSize: 1024}
	indexed, err := decoder.DecodePageRanges(context.Background(), "multi.parquet", foot, []int{0}, ranges)
	require.NoError(t, err)
	complete, err := decoder.Decode(context.Background(), "multi.parquet", foot, []int{0})
	require.NoError(t, err)
	var indexedRows, expectedRows int
	for _, batch := range indexed {
		indexedRows += len(batch.Rows)
	}
	for _, batch := range complete {
		for _, row := range batch.Rows {
			if row[0].GetInt64() < 100 {
				expectedRows++
			}
		}
	}
	require.Equal(t, expectedRows, indexedRows)
}

func TestReaderFallbackProjectionResidualFilterAndLimit(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"test.parquet": data}}
	decoder := ArrowDecoder{Store: store, BatchSize: 64}

	// The predicate is approved for metadata pruning on the unprojected id
	// column, while the residual filter runs on the projected name column. The
	// fixture has no page index for this path, so the reader must safely fall
	// back to row-group decoding without dropping the projected value.
	reader := NewReaderWithPushdown(store, []string{"test.parquet"}, PushdownOptions{
		Projection: []int{1},
		RowGroupPredicates: []MetadataPredicate{{
			Column: 0, Operation: PredicateEqual, Value: int64(5),
		}},
		Filter: func(row []types.Datum) (bool, error) {
			return strings.HasSuffix(row[0].GetString(), "_5"), nil
		},
		Limit: 1,
	}, decoder, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, [][]types.Datum{{types.NewStringDatum("name_5")}}, batch.Rows)
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, int64(1), reader.ScanMetrics().Rows)
}

func TestArrowDecoderShortPageRangeResponseFailsClosed(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	base := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	footer, err := ReadFooter(context.Background(), base, "indexed.parquet", 0)
	require.NoError(t, err)
	store := shortReadStore{ObjectStore: base, maxBytes: 8}
	ranges := []PageReadRange{{RowGroup: 0, RowStart: 0, RowEnd: 10, ColumnOrdinal: 0, Offset: 821, Length: 113, Ownership: PageRangeOwnershipQueued}}
	_, err = (ArrowDecoder{Store: store, BatchSize: 16}).DecodePageRanges(
		context.Background(), "indexed.parquet", footer, []int{0},
		ranges,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, PageRangeOwnershipReleased, ranges[0].Ownership)
}

func TestArrowDecoderReleasesPageRangeOwnershipOnSuccess(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "indexed.parquet", 0)
	require.NoError(t, err)
	ranges := []PageReadRange{{RowGroup: 0, RowStart: 0, RowEnd: 10, ColumnOrdinal: 0, Offset: 821, Length: 113, Ownership: PageRangeOwnershipQueued}}
	_, err = (ArrowDecoder{Store: store, BatchSize: 16}).DecodePageRanges(context.Background(), "indexed.parquet", footer, []int{0}, ranges)
	require.NoError(t, err)
	require.Equal(t, PageRangeOwnershipReleased, ranges[0].Ownership)

	_, err = (ArrowDecoder{Store: store, BatchSize: 16}).DecodePageRanges(context.Background(), "indexed.parquet", footer, []int{0}, ranges)
	require.ErrorIs(t, err, ErrPageRangeUnsupported)
}

func TestArrowDatumRejectsUnsupportedType(t *testing.T) {
	builder := array.NewTimestampBuilder(memory.DefaultAllocator, &arrow.TimestampType{Unit: arrow.Nanosecond})
	builder.Append(1)
	values := builder.NewArray()
	builder.Release()
	defer values.Release()
	_, err := arrowDatum(values, 0)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrColumnarUnsupported))
}

type fixtureStore struct{ data []byte }

func (s fixtureStore) Size(context.Context, string) (int64, error) { return int64(len(s.data)), nil }

func (s fixtureStore) ReadRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	return s.data[offset : offset+length], nil
}

type shortReadStore struct {
	ObjectStore
	maxBytes int
}

func (s shortReadStore) ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	data, err := s.ObjectStore.ReadRange(ctx, key, offset, length)
	if err != nil || len(data) <= s.maxBytes {
		return data, err
	}
	return data[:s.maxBytes], nil
}

func TestColumnVectorFromArrowPreservesTypedValuesAndNulls(t *testing.T) {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.Append(10)
	builder.AppendNull()
	builder.Append(30)
	values := builder.NewArray()
	builder.Release()
	defer values.Release()
	vector, err := columnVectorFromArrow(values)
	require.NoError(t, err)
	require.Equal(t, external.ColumnVectorInt64, vector.Kind)
	require.Equal(t, 3, vector.Length)
	require.Equal(t, []bool{true, false, true}, vector.Validity)
	batch, err := external.NewTypedColumnarBatch(3, []external.ColumnVector{vector}, nil, "snapshot", "schema")
	require.NoError(t, err)
	rows, err := batch.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(10), rows[0][0].GetInt64())
	require.True(t, rows[1][0].IsNull())
	require.Equal(t, int64(30), rows[2][0].GetInt64())
}

func TestColumnVectorFromArrowRejectsNestedType(t *testing.T) {
	builder := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int64)
	builder.Append(true)
	builder.ValueBuilder().(*array.Int64Builder).Append(1)
	values := builder.NewArray()
	builder.Release()
	defer values.Release()
	_, err := columnVectorFromArrow(values)
	require.ErrorIs(t, err, ErrColumnarUnsupported)
}
