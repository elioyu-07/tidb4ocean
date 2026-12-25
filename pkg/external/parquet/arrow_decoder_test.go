// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestArrowDecoderReadsRealParquetFixture(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := fixtureStore{data: data}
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

type fixtureStore struct{ data []byte }

func (s fixtureStore) Size(context.Context, string) (int64, error) { return int64(len(s.data)), nil }

func (s fixtureStore) ReadRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	return s.data[offset : offset+length], nil
}
