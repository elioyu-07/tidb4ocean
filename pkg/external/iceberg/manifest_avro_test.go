// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	"github.com/stretchr/testify/require"
)

func TestAvroManifestLoaderPlansLiveDataFilesFromRealIcebergOCF(t *testing.T) {
	store := fixtureObjectStore{objects: map[string][]byte{
		"manifest-list.avro": readIcebergFixture(t, "manifest-list.avro"),
		"analytics/orders/metadata/bdcc99f1-8bd5-4f1a-b00a-ac97ff53c5bc-m0.avro": readIcebergFixture(t, "manifest.avro"),
	}}
	loader := AvroManifestLoader{Store: store}
	tasks, err := loader.Plan(context.Background(), 6822020834050607457, "manifest-list.avro")
	require.NoError(t, err)
	require.Equal(t, []ScanTask{{
		SnapshotID: "6822020834050607457", Manifest: "s3://warehouse/analytics/orders/metadata/bdcc99f1-8bd5-4f1a-b00a-ac97ff53c5bc-m0.avro", DataFiles: []string{"s3://warehouse/analytics/orders/data/00000-0-bdcc99f1-8bd5-4f1a-b00a-ac97ff53c5bc.parquet"},
		RecordCount: 3, RecordCountKnown: true,
	}}, tasks)
}

func readIcebergFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)
	return data
}

type fixtureObjectStore struct{ objects map[string][]byte }

func (s fixtureObjectStore) Size(_ context.Context, key string) (int64, error) {
	return int64(len(s.objects[key])), nil
}

func (s fixtureObjectStore) ReadRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	return s.objects[key][offset : offset+length], nil
}

var _ externalparquet.ObjectStore = fixtureObjectStore{}
