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
	require.Len(t, indexes.Dictionary, 100)
	require.NotNil(t, indexes.Bloom)
	require.NotEmpty(t, indexes.ColumnPages)
	require.NotEmpty(t, indexes.OffsetPages)
	require.True(t, indexes.ColumnPages[0].HasMinMax)
	require.Equal(t, int64(0), indexes.ColumnPages[0].FirstRow)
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
