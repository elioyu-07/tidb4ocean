// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
)

func benchmarkPruneGroups() []RowGroupMetadata {
	groups := make([]RowGroupMetadata, 128)
	for index := range groups {
		start := int64(index * 100)
		groups[index] = RowGroupMetadata{Index: index, NumRows: 100, Columns: map[int]RowGroupColumnMetadata{0: {HasMinMax: true, Min: start, Max: start + 99}}}
	}
	return groups
}

func BenchmarkPruneRowGroupsBounded(b *testing.B) {
	groups := benchmarkPruneGroups()
	predicates := []MetadataPredicate{{Column: 0, Operation: PredicateGreaterEqual, Value: int64(6400)}}
	for _, parallel := range []bool{false, true} {
		name := "serial"
		options := MetadataPruneOptions{Workers: 1, Threshold: 1000}
		if parallel {
			name = "bounded_parallel"
			options = MetadataPruneOptions{Workers: 4, Threshold: 1}
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, err := PruneRowGroupsBounded(context.Background(), groups, predicates, options); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkColumnarBatchMaterialization(b *testing.B) {
	columns := make([][]types.Datum, 8)
	for column := range columns {
		columns[column] = make([]types.Datum, 4096)
		for row := range columns[column] {
			columns[column][row] = types.NewIntDatum(int64(column*100000 + row))
		}
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		batch := external.ExternalBatch{Columnar: &external.ColumnarBatch{RowCount: 4096, Columns: columns}}
		if _, err := batch.MaterializeRows(); err != nil {
			b.Fatal(err)
		}
	}
}
