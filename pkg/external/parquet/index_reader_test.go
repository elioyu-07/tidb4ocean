// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"io"
	"os"
	"testing"

	parquetformat "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/stretchr/testify/require"
)

func TestDecodeDictionaryValues(t *testing.T) {
	values, err := decodeDictionaryValues([]byte{1, 0, 0, 0, 2, 0, 0, 0}, 2, parquetformat.Types.Int32)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(2)}, values)

	values, err = decodeDictionaryValues([]byte{3, 0, 0, 0, 'f', 'o', 'o'}, 1, parquetformat.Types.ByteArray)
	require.NoError(t, err)
	require.Equal(t, []any{[]byte("foo")}, values)
}

func TestDecodeDictionaryValuesRejectsTruncatedPage(t *testing.T) {
	_, err := decodeDictionaryValues([]byte{1, 0}, 1, parquetformat.Types.Int32)
	require.Error(t, err)
	values, err := decodeDictionaryValuesWithTypeLength([]byte("abcdef"), 2, parquetformat.Types.FixedLenByteArray, 3)
	require.NoError(t, err)
	require.Equal(t, []any{[]byte("abc"), []byte("def")}, values)
	_, err = decodeDictionaryValues([]byte{1}, 1, parquetformat.Types.Int96)
	require.Error(t, err)
}

type fakeColumnIndex struct {
	nulls []bool
	mins  [][]byte
	maxs  [][]byte
}

func (f fakeColumnIndex) GetNullPages() []bool                   { return f.nulls }
func (fakeColumnIndex) IsSetNullCounts() bool                    { return false }
func (fakeColumnIndex) GetNullCounts() []int64                   { return nil }
func (fakeColumnIndex) GetBoundaryOrder() metadata.BoundaryOrder { return metadata.Ascending }
func (f fakeColumnIndex) GetMinValues() [][]byte                 { return f.mins }
func (f fakeColumnIndex) GetMaxValues() [][]byte                 { return f.maxs }
func (fakeColumnIndex) GetRepetitionLevelHistograms() []int64    { return nil }
func (fakeColumnIndex) GetDefinitionLevelHistograms() []int64    { return nil }

type fakeOffsetIndex struct {
	locations []*metadata.PageLocation
}

func (f fakeOffsetIndex) GetPageLocations() []*metadata.PageLocation { return f.locations }
func (fakeOffsetIndex) GetUnencodedByteArrayDataBytes() []int64      { return nil }

func TestNormalizePageIndexesRejectsMalformedMetadata(t *testing.T) {
	_, err := normalizeColumnIndex(fakeColumnIndex{nulls: []bool{false}, mins: [][]byte{{1}}}, parquetformat.Types.Boolean)
	require.Error(t, err)
	min := []byte{1, 0, 0, 0}
	max := []byte{0, 0, 0, 0}
	_, err = normalizeColumnIndex(fakeColumnIndex{nulls: []bool{false}, mins: [][]byte{min}, maxs: [][]byte{max}}, parquetformat.Types.Int32)
	require.Error(t, err)
	_, err = normalizeOffsetIndex(fakeOffsetIndex{locations: []*metadata.PageLocation{nil}})
	require.Error(t, err)
	_, err = normalizeOffsetIndex(fakeOffsetIndex{locations: []*metadata.PageLocation{{Offset: 4, CompressedPageSize: 0, FirstRowIndex: 0}}})
	require.Error(t, err)
	_, err = normalizeOffsetIndex(fakeOffsetIndex{locations: []*metadata.PageLocation{{Offset: 4, CompressedPageSize: 1, FirstRowIndex: 1}, {Offset: 3, CompressedPageSize: 1, FirstRowIndex: 0}}})
	require.Error(t, err)
	_, err = normalizeOffsetIndex(fakeOffsetIndex{locations: []*metadata.PageLocation{{Offset: 4, CompressedPageSize: 4, FirstRowIndex: 0}, {Offset: 6, CompressedPageSize: 1, FirstRowIndex: 1}}})
	require.Error(t, err)
}

type indexTestBloomHasher struct{}

func (indexTestBloomHasher) Sum64(value []byte) uint64 {
	var result uint64
	for _, b := range value {
		result = result*131 + uint64(b)
	}
	return result
}
func (indexTestBloomHasher) Sum64s(values [][]byte) []uint64 {
	result := make([]uint64, len(values))
	for i, value := range values {
		result[i] = indexTestBloomHasher{}.Sum64(value)
	}
	return result
}

type indexTestBloom struct {
	values map[uint64]bool
}

func (b indexTestBloom) Hasher() metadata.Hasher     { return indexTestBloomHasher{} }
func (b indexTestBloom) CheckHash(value uint64) bool { return b.values[value] }
func (b indexTestBloom) Size() int64                 { return 32 }

func TestBloomAdapterUsesPhysicalEncoding(t *testing.T) {
	hasher := indexTestBloomHasher{}
	bloom := bloomAdapter{filter: indexTestBloom{values: map[uint64]bool{hasher.Sum64([]byte{42, 0, 0, 0, 0, 0, 0, 0}): true}}, physicalType: parquetformat.Types.Int64}
	require.True(t, bloom.MayContain(int64(42)))
	require.False(t, bloom.MayContain(int64(43)))
	require.True(t, (bloomAdapter{physicalType: parquetformat.Types.Int64}).MayContain(int64(43)))
	require.True(t, (bloomAdapter{filter: indexTestBloom{}, physicalType: parquetformat.Types.Int96}).MayContain([]byte("unknown")))
}

func TestLoadIndexMetadataRejectsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := LoadIndexMetadata(ctx, nil, "file.parquet", Footer{}, 0, 0, 0)
	require.ErrorIs(t, err, context.Canceled)
}

func TestLoadIndexMetadataReadsRealDictionaryBloomAndPageIndexFixture(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "indexed.parquet", 0)
	require.NoError(t, err)
	indexes, err := LoadIndexMetadata(context.Background(), store, "indexed.parquet", footer, 0, 0, 0)
	require.NoError(t, err)
	require.True(t, indexes.Validated)
	require.Equal(t, "page_index", indexes.Source)
	require.Len(t, indexes.Dictionary, 100)
	require.NotNil(t, indexes.Bloom)
	require.True(t, indexes.Bloom.MayContain(int64(42)))
	require.False(t, indexes.Bloom.MayContain(int64(1000000)))
	require.NotEmpty(t, indexes.ColumnPages)
	require.NotEmpty(t, indexes.OffsetPages)
	require.Len(t, indexes.ColumnPages, len(indexes.OffsetPages))
	require.True(t, indexes.ColumnPages[0].HasMinMax)
	require.Equal(t, int64(0), indexes.ColumnPages[0].FirstRow)
}

func TestLoadIndexMetadataRetainsUnknownBloomAndRejectsMalformedPayload(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	base := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	footer, err := ReadFooter(context.Background(), base, "indexed.parquet", 0)
	require.NoError(t, err)
	meta, err := metadata.NewFileMetaData(footer.Metadata, nil)
	require.NoError(t, err)
	chunk, err := meta.RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	require.Greater(t, chunk.BloomFilterLength(), int32(0))

	corrupt := append([]byte(nil), data...)
	corrupt[chunk.BloomFilterOffset()] ^= 0xff
	corruptStore := &memoryStore{objects: map[string][]byte{"indexed.parquet": corrupt}}
	_, err = LoadIndexMetadata(context.Background(), corruptStore, "indexed.parquet", footer, 0, 0, 0)
	require.Error(t, err)

	shortStore := &shortBloomStore{memoryStore: base, offset: chunk.BloomFilterOffset(), length: int64(chunk.BloomFilterLength())}
	_, err = LoadIndexMetadata(context.Background(), shortStore, "indexed.parquet", footer, 0, 0, 0)
	require.Error(t, err)
}

type shortBloomStore struct {
	*memoryStore
	offset int64
	length int64
}

func (s *shortBloomStore) ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	data, err := s.memoryStore.ReadRange(ctx, key, offset, length)
	if err != nil {
		return nil, err
	}
	if offset >= s.offset && offset < s.offset+s.length && len(data) > 0 {
		return data[:len(data)-1], nil
	}
	return data, nil
}

func TestLoadIndexMetadataAllowsMissingBloomFilter(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"plain.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "plain.parquet", 0)
	require.NoError(t, err)
	indexes, err := LoadIndexMetadata(context.Background(), store, "plain.parquet", footer, 0, 0, 0)
	require.NoError(t, err)
	require.Nil(t, indexes.Bloom)
	require.Empty(t, indexes.ColumnPages)
	require.Empty(t, indexes.OffsetPages)
}

func TestArrowDecoderDecodePageRangesUsesRealFixture(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "indexed.parquet", 0)
	require.NoError(t, err)
	decoder := ArrowDecoder{Store: store, BatchSize: 16}
	batches, err := decoder.DecodePageRanges(context.Background(), "indexed.parquet", footer, []int{0}, []PageReadRange{{RowGroup: 0, RowStart: 0, RowEnd: 10, ColumnOrdinal: 0, Offset: 821, Length: 113, Ownership: "queued"}})
	require.NoError(t, err)
	require.NotEmpty(t, batches)
	require.Len(t, batches[0].Rows, 10)
	require.Equal(t, int64(0), batches[0].Rows[0][0].GetInt64())
	require.Equal(t, int64(9), batches[0].Rows[9][0].GetInt64())
}

func TestArrowDecoderDecodePageRangesNilProjectionReadsAllColumns(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "indexed.parquet", 0)
	require.NoError(t, err)
	decoder := ArrowDecoder{Store: store, BatchSize: 16}
	batches, err := decoder.DecodePageRanges(context.Background(), "indexed.parquet", footer, nil, []PageReadRange{{RowGroup: 0, RowStart: 0, RowEnd: 10, ColumnOrdinal: 0, Offset: 821, Length: 113, Ownership: "queued"}})
	require.NoError(t, err)
	require.NotEmpty(t, batches)
	require.Len(t, batches[0].Rows, 10)
	require.NotEmpty(t, batches[0].Rows[0])
}

func TestReaderUsesDictionaryMissBeforeDecode(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_sparse_dictionary_bloom.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"sparse.parquet": data}}
	reader := NewReaderWithPushdown(store, []string{"sparse.parquet"}, PushdownOptions{
		Projection:         []int{0},
		RowGroupPredicates: []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(50)}},
	}, ArrowDecoder{Store: store, BatchSize: 16}, 0)
	require.NoError(t, reader.Open(context.Background()))
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	metrics := reader.ScanMetrics()
	require.Equal(t, int64(1), metrics.PrunedFiles)
	require.Greater(t, metrics.PrunedRowGroups, int64(0))
}

func TestReaderPageRangePathKeepsImplicitProjection(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_dictionary_bloom_page_index.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"indexed.parquet": data}}
	reader := NewReaderWithPushdown(store, []string{"indexed.parquet"}, PushdownOptions{
		RowGroupPredicates: []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(0)}},
	}, ArrowDecoder{Store: store, BatchSize: 16}, 0)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.NotEmpty(t, batch.Rows)
	require.NotEmpty(t, batch.Rows[0])
}

func TestLoadIndexMetadataReadsMultiPageFixture(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_multi_page.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"multi.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "multi.parquet", 0)
	require.NoError(t, err)
	indexes, err := LoadIndexMetadata(context.Background(), store, "multi.parquet", footer, 0, 0, 0)
	require.NoError(t, err)
	require.Greater(t, len(indexes.ColumnPages), 1)
	require.Len(t, indexes.ColumnPages, len(indexes.OffsetPages))
}

func TestMultiPageFixtureSelectionAndDecodeAvoidsDisjointBounds(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_multi_page.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"multi.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "multi.parquet", 0)
	require.NoError(t, err)
	groups, err := InspectRowGroupsFromStore(context.Background(), store, "multi.parquet", footer, 0)
	require.NoError(t, err)
	ranges, decisions, err := SelectPageRanges(groups[0], []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}}, "snapshot-1")
	require.NoError(t, err)
	require.NotEmpty(t, ranges)
	pruned := 0
	for _, decision := range decisions {
		if decision.Decision == "pruned" {
			pruned++
		}
	}
	require.Greater(t, pruned, 0)
	batches, err := (ArrowDecoder{Store: store, BatchSize: 1024}).DecodePageRanges(context.Background(), "multi.parquet", footer, []int{0}, ranges)
	require.NoError(t, err)
	var rows int
	for _, batch := range batches {
		for _, row := range batch.Rows {
			rows++
			require.Less(t, row[0].GetInt64(), int64(100))
		}
	}
	require.Greater(t, rows, 0)
}

func TestLoadIndexMetadataReadsDataPageV2Fixture(t *testing.T) {
	data, err := os.ReadFile("testdata/indexed_multi_page_v2.parquet")
	require.NoError(t, err)
	store := &memoryStore{objects: map[string][]byte{"multi-v2.parquet": data}}
	footer, err := ReadFooter(context.Background(), store, "multi-v2.parquet", 0)
	require.NoError(t, err)
	indexes, err := LoadIndexMetadata(context.Background(), store, "multi-v2.parquet", footer, 0, 0, 0)
	require.NoError(t, err)
	require.Greater(t, len(indexes.ColumnPages), 1)
	require.Len(t, indexes.ColumnPages, len(indexes.OffsetPages))
	ranges, _, err := SelectPageRanges(RowGroupMetadata{Index: 0, NumRows: 100000, Columns: map[int]RowGroupColumnMetadata{
		0: {Pages: indexes.ColumnPages},
	}}, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}}, "snapshot-v2")
	require.NoError(t, err)
	require.NotEmpty(t, ranges)
}
