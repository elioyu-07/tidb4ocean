// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"encoding/json"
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
		Metrics: IcebergDataFileMetrics{RecordCount: 3, RecordCountKnown: true, FileSizeBytes: 954, FileSizeKnown: true, Provenance: "manifest"},
	}}, tasks)
}

func TestScanTaskRetainsPartitionSpecAndMetricsIdentity(t *testing.T) {
	task := ScanTask{SnapshotID: "7", Manifest: "manifest", PartitionSpecID: 9, SchemaID: 3, Content: 0, DataFiles: []string{"file.parquet"}, Metrics: IcebergDataFileMetrics{RecordCount: 4, RecordCountKnown: true, FileSizeBytes: 20, FileSizeKnown: true, Provenance: "manifest"}}
	encoded, err := json.Marshal(task)
	require.NoError(t, err)
	var decoded ScanTask
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, task.PartitionSpecID, decoded.PartitionSpecID)
	require.Equal(t, task.SchemaID, decoded.SchemaID)
	require.Equal(t, task.Metrics, decoded.Metrics)
}

func TestManifestFieldIDMapsResolveAgainstPinnedSchema(t *testing.T) {
	metadata := TableMetadata{
		CurrentSchemaID: 2,
		Schemas:         []Schema{{SchemaID: 2, Fields: []Field{{ID: 2, Name: "customer_key"}}}},
		PartitionSpecs:  []IcebergPartitionSpec{{SpecID: 1, Fields: []IcebergPartitionField{{SourceID: 2, FieldID: 1000, Name: "customer_day", Transform: "day"}}}},
	}
	resolver, err := manifestFieldResolverFor(metadata)
	require.NoError(t, err)

	partition := make(map[string]any)
	mergeMetadataMap(partition, map[string]any{"1000": "2026-12-31"}, resolver.partition)
	bounds := make(map[string]any)
	mergeMetadataMap(bounds, map[string]any{"2": int64(42)}, resolver.data)

	require.Equal(t, map[string]any{"customer_day": "2026-12-31"}, partition)
	require.Equal(t, map[string]any{"customer_key": int64(42)}, bounds)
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
