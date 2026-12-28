// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestSelectPageRangesPrunesByBoundsAndPreservesUnknown(t *testing.T) {
	group := RowGroupMetadata{Index: 0, NumRows: 30, Columns: map[int]RowGroupColumnMetadata{
		0: {Pages: []PageMetadata{
			{PageOrdinal: 0, FirstRow: 0, CompressedOffset: 100, CompressedSize: 10, HasMinMax: true, Min: int64(0), Max: int64(9)},
			{PageOrdinal: 1, FirstRow: 10, CompressedOffset: 110, CompressedSize: 10, HasMinMax: true, Min: int64(10), Max: int64(19)},
			{PageOrdinal: 2, FirstRow: 20, CompressedOffset: 120, CompressedSize: 10},
		}}},
	}
	ranges, decisions, err := SelectPageRanges(group, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(15)}}, "7")
	require.NoError(t, err)
	require.Len(t, ranges, 1)
	require.Equal(t, int64(110), ranges[0].Offset)
	require.Equal(t, int64(10), ranges[0].Length)
	require.Equal(t, int64(10), ranges[0].RowStart)
	require.Equal(t, int64(20), ranges[0].RowEnd)
	require.Len(t, decisions, 3)
	require.Equal(t, "pruned", decisions[0].Decision)
	require.Equal(t, "selected", decisions[1].Decision)
	require.Equal(t, "equality", decisions[1].PredicateKind)
	require.Equal(t, "7", decisions[1].SnapshotID)
	require.Equal(t, "uncertain", decisions[2].Decision)
}

func TestSelectPageRangesHandlesRangeAndCoalescing(t *testing.T) {
	group := RowGroupMetadata{Index: 0, NumRows: 20, Columns: map[int]RowGroupColumnMetadata{
		0: {Pages: []PageMetadata{
			{PageOrdinal: 0, FirstRow: 0, CompressedOffset: 100, CompressedSize: 10, HasMinMax: true, Min: int64(0), Max: int64(9)},
			{PageOrdinal: 1, FirstRow: 10, CompressedOffset: 110, CompressedSize: 10, HasMinMax: true, Min: int64(10), Max: int64(19)},
		}},
	}}
	ranges, _, err := SelectPageRanges(group, []MetadataPredicate{{Column: 0, Operation: PredicateRange, Value: []external.DynamicFilterInterval{{Min: 5, Max: 15}}}}, "7")
	require.NoError(t, err)
	require.Len(t, ranges, 1)
	require.Equal(t, int64(100), ranges[0].Offset)
	require.Equal(t, int64(20), ranges[0].Length)
	require.Equal(t, int64(0), ranges[0].RowStart)
	require.Equal(t, int64(20), ranges[0].RowEnd)
}

func TestValidatePageReadRange(t *testing.T) {
	require.NoError(t, validatePageReadRange(PageReadRange{Offset: 10, Length: 20, RowStart: 0, RowEnd: 10}, 100))
	require.Error(t, validatePageReadRange(PageReadRange{Offset: 90, Length: 20}, 100))
	require.Error(t, validatePageReadRange(PageReadRange{Offset: 10, Length: 1, RowStart: 5, RowEnd: 4}, 100))
}

func TestSelectPageRangesRetainsMalformedPageMetadata(t *testing.T) {
	group := RowGroupMetadata{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
		0: {Pages: []PageMetadata{{PageOrdinal: 0, FirstRow: 0, CompressedOffset: 100, CompressedSize: 0, HasMinMax: true, Min: int64(9), Max: int64(1)}}},
	}}
	ranges, decisions, err := SelectPageRanges(group, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(5)}}, "7")
	require.NoError(t, err)
	require.Empty(t, ranges)
	require.Len(t, decisions, 1)
	require.Equal(t, "uncertain", decisions[0].Decision)
}

func TestSelectPageRangesKeepsNullOnlyPagesEligible(t *testing.T) {
	group := RowGroupMetadata{Index: 0, NumRows: 10, Columns: map[int]RowGroupColumnMetadata{
		0: {Pages: []PageMetadata{
			{PageOrdinal: 0, FirstRow: 0, CompressedOffset: 100, CompressedSize: 10, NullOnly: true},
			{PageOrdinal: 1, FirstRow: 5, CompressedOffset: 110, CompressedSize: 10, HasMinMax: true, Min: int64(1), Max: int64(2)},
		}},
	}}
	ranges, decisions, err := SelectPageRanges(group, []MetadataPredicate{{Column: 0, Operation: PredicateIsNull}}, "snapshot")
	require.NoError(t, err)
	require.Len(t, ranges, 1)
	require.Equal(t, "selected", decisions[0].Decision)
	require.Equal(t, "uncertain", decisions[1].Decision)
}
