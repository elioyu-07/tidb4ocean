// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func TestRESTCatalogLoadsLatestSnapshotAndSchema(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/namespaces/analytics/tables/orders", r.URL.Path)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{
				"current-schema-id": 0,
				"schemas": []any{map[string]any{"schema-id": 0, "fields": []any{
					map[string]any{"id": 1, "name": "id", "required": true, "type": "long"},
					map[string]any{"id": 2, "name": "name", "required": false, "type": "string"},
				}}},
				"current-snapshot-id": 42,
				"snapshots":           []any{map[string]any{"snapshot-id": 42, "manifest-list": "manifests-42"}},
			},
		})
	}))
	defer server.Close()

	provider := &Provider{Catalog: &RESTCatalog{BaseURL: server.URL}, Namespace: "analytics", Table: "orders"}
	columns, err := provider.Schema(context.Background(), external.ExternalIdentity{})
	require.NoError(t, err)
	require.Len(t, columns, 2)
	require.Equal(t, "id", columns[0].Name.O)
	require.Equal(t, "name", columns[1].Name.O)

	result, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.NoError(t, err)
	r := result.(*reader)
	require.Equal(t, int64(42), r.SnapshotID())
	require.NoError(t, r.Open(context.Background()))
}

func TestRESTCatalogRejectsUnsupportedFormatVersion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{
			"format-version": 4, "current-schema-id": 0,
			"schemas":             []any{map[string]any{"schema-id": 0, "fields": []any{map[string]any{"id": 1, "name": "id", "type": "long"}}}},
			"current-snapshot-id": 1, "snapshots": []any{map[string]any{"snapshot-id": 1, "manifest-list": "manifest"}},
		}})
	}))
	defer server.Close()
	_, err := (&RESTCatalog{BaseURL: server.URL}).LoadTablePath(context.Background(), []string{"analytics"}, "orders")
	require.ErrorIs(t, err, ErrUnsupportedFormatVersion)
}

func TestProviderFailsClosedWhenDeleteSemanticsArePresent(t *testing.T) {
	provider := &Provider{Namespace: "analytics", Table: "orders", Catalog: fakeCatalog{metadata: TableMetadata{
		CurrentSchemaID: 0, Schemas: []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
		CurrentSnapshot: 7, Snapshots: []Snapshot{{SnapshotID: 7, ManifestList: "manifest-list-7"}}, ManifestLists: map[int64]string{7: "manifest-list-7"},
	}}, Manifests: manifestTaskLoader{tasks: []ScanTask{{SnapshotID: "7", Manifest: "manifest", DataFiles: []string{"file.parquet"}, DeleteFilesPresent: true}}}}
	_, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.ErrorIs(t, err, ErrDeleteSemanticsUnsupported)
}

func TestProviderPlannerStatsPreserveUnknownMetrics(t *testing.T) {
	provider := &Provider{Manifests: manifestTaskLoader{tasks: []ScanTask{
		{SnapshotID: "7", Manifest: "m1", DataFiles: []string{"f1"}, Metrics: IcebergDataFileMetrics{RecordCount: 3, RecordCountKnown: true, FileSizeBytes: 10, FileSizeKnown: true}},
		{SnapshotID: "7", Manifest: "m2", DataFiles: []string{"f2"}, Metrics: IcebergDataFileMetrics{}},
	}}, Namespace: "analytics", Table: "orders"}
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema", MetadataLocation: "metadata", SnapshotID: 7, ManifestList: "manifest", Provider: "iceberg-rest"})
	require.NoError(t, err)
	stats, err := provider.PlannerStats(context.Background(), objectContext)
	require.NoError(t, err)
	require.False(t, stats.RowsKnown)
	require.False(t, stats.BytesKnown)
	require.Contains(t, stats.UnknownReasons, "missing_record_count")
}

func TestRESTCatalogPlannerStatsUsesPinnedManifestLoader(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema",
		MetadataLocation: "metadata", SnapshotID: 7, ManifestList: "manifest", Provider: "iceberg-rest",
	})
	require.NoError(t, err)
	catalog := &RESTCatalog{Manifests: manifestTaskLoader{tasks: []ScanTask{
		{SnapshotID: "7", DataFiles: []string{"f1"}, Metrics: IcebergDataFileMetrics{
			RecordCount: 12, RecordCountKnown: true, FileSizeBytes: 345, FileSizeKnown: true,
		}},
	}}}
	stats, err := catalog.PlannerStats(context.Background(), objectContext)
	require.NoError(t, err)
	require.True(t, stats.RowsKnown)
	require.Equal(t, float64(12), stats.Rows)
	require.True(t, stats.BytesKnown)
	require.Equal(t, int64(345), stats.Bytes)
	require.Equal(t, int64(1), stats.FilesSelected)
}

type manifestTaskLoader struct{ tasks []ScanTask }

func (l manifestTaskLoader) Plan(context.Context, int64, string) ([]ScanTask, error) {
	return l.tasks, nil
}

func TestNewConnectorFactoryBuildsProviderFromTableIdentity(t *testing.T) {
	factory := NewConnectorFactory(fakeCatalog{metadata: TableMetadata{
		CurrentSchemaID: 0,
		Schemas:         []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
		CurrentSnapshot: 1,
		Snapshots:       []Snapshot{{SnapshotID: 1, ManifestList: "manifest-list-1"}},
		ManifestLists:   map[int64]string{1: "manifest-list-1"},
	}}, nil)
	provider, err := factory(context.Background(), &model.TableInfo{
		ExternalNamespace: "analytics", ExternalTableName: "orders",
	})
	require.NoError(t, err)
	columns, err := provider.(external.SchemaProvider).Schema(context.Background(), external.ExternalIdentity{})
	require.NoError(t, err)
	require.Equal(t, "id", columns[0].Name.O)
}

func TestProviderPlansDeterministicManifestTasksForFixedSnapshot(t *testing.T) {
	provider := &Provider{
		Catalog:   &RESTCatalog{BaseURL: "http://catalog.invalid"},
		Namespace: "analytics", Table: "orders",
		Manifests: JSONManifestLoader{Load: func(_ context.Context, path string) ([]string, error) {
			if path == "manifest-list-7" {
				return []string{"manifest-a", "manifest-b"}, nil
			}
			return []string{"file-" + path + ".parquet"}, nil
		}},
	}
	provider.Catalog = fakeCatalog{metadata: TableMetadata{
		CurrentSchemaID: 0,
		Schemas:         []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
		CurrentSnapshot: 7,
		Snapshots:       []Snapshot{{SnapshotID: 7, ManifestList: "manifest-list-7"}},
		ManifestLists:   map[int64]string{7: "manifest-list-7"},
	}}
	result, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.NoError(t, err)
	tasks := result.(*reader).Tasks()
	require.Equal(t, []ScanTask{
		{SnapshotID: "7", Manifest: "manifest-a", DataFiles: []string{"file-manifest-a.parquet"}},
		{SnapshotID: "7", Manifest: "manifest-b", DataFiles: []string{"file-manifest-b.parquet"}},
	}, tasks)
	metrics := result.(*reader).ScanMetrics()
	require.Equal(t, int64(2), metrics.SelectedFiles)
	require.Equal(t, int64(7), metrics.SnapshotID)
}

func TestProviderPrunesManifestTasksBeforeReader(t *testing.T) {
	provider := &Provider{
		Namespace: "analytics", Table: "orders",
		Catalog: fakeCatalog{metadata: TableMetadata{
			CurrentSchemaID: 0,
			Schemas:         []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
			CurrentSnapshot: 7,
			Snapshots:       []Snapshot{{SnapshotID: 7, ManifestList: "manifest-list-7"}},
			ManifestLists:   map[int64]string{7: "manifest-list-7"},
		}},
		Manifests: JSONManifestLoader{Load: func(_ context.Context, path string) ([]string, error) {
			if path == "manifest-list-7" {
				return []string{"manifest-a", "manifest-b"}, nil
			}
			return []string{"file-" + path + ".parquet"}, nil
		}},
		Prune: func(task ScanTask) bool { return task.Manifest == "manifest-a" },
	}
	result, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.NoError(t, err)
	reader := result.(*reader)
	require.Len(t, reader.Tasks(), 1)
	metrics := reader.ScanMetrics()
	require.Equal(t, int64(1), metrics.SelectedFiles)
	require.Equal(t, int64(1), metrics.PrunedFiles)
	require.Equal(t, "partition-pruning", metrics.PushedDown)
	require.Equal(t, "sql-filter", metrics.Residual)
}

func TestProviderUsesProductionParquetDecoder(t *testing.T) {
	data, err := os.ReadFile("../../../lightning/pkg/importer/testdata/test.parquet")
	require.NoError(t, err)
	store := icebergFixtureStore{data: data}
	provider := &Provider{
		Namespace: "analytics", Table: "orders", Store: store,
		Decoder: externalparquet.ArrowDecoder{Store: store, BatchSize: 64},
		Catalog: fakeCatalog{metadata: TableMetadata{
			CurrentSchemaID: 0,
			Schemas:         []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
			CurrentSnapshot: 7,
			Snapshots:       []Snapshot{{SnapshotID: 7, ManifestList: "manifest-list-7"}},
			ManifestLists:   map[int64]string{7: "manifest-list-7"},
		}},
		Manifests: JSONManifestLoader{Load: func(_ context.Context, path string) ([]string, error) {
			if path == "manifest-list-7" {
				return []string{"manifest-a"}, nil
			}
			return []string{"test.parquet"}, nil
		}},
	}
	result, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.NoError(t, err)
	require.NoError(t, result.Open(context.Background()))
	batch, err := result.Next(context.Background())
	require.NoError(t, err)
	require.NotEmpty(t, batch.Rows)
	require.NoError(t, result.Close())
}

func TestProviderReloadsSnapshotForEachStatement(t *testing.T) {
	catalog := &mutableCatalog{metadata: TableMetadata{
		CurrentSchemaID: 0,
		Schemas:         []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
		CurrentSnapshot: 7,
		Snapshots:       []Snapshot{{SnapshotID: 7, ManifestList: "manifest-list-7"}},
		ManifestLists:   map[int64]string{7: "manifest-list-7"},
	}}
	provider := &Provider{Catalog: catalog, Namespace: "analytics", Table: "orders", Manifests: JSONManifestLoader{
		Load: func(_ context.Context, path string) ([]string, error) {
			return []string{"file-" + path + ".parquet"}, nil
		},
	}}
	first, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.NoError(t, err)
	require.Equal(t, int64(7), first.(*reader).SnapshotID())

	catalog.metadata.CurrentSnapshot = 8
	catalog.metadata.Snapshots = []Snapshot{{SnapshotID: 8, ManifestList: "manifest-list-8"}}
	catalog.metadata.ManifestLists = map[int64]string{8: "manifest-list-8"}
	second, err := provider.NewReader(context.Background(), &model.TableInfo{})
	require.NoError(t, err)
	require.Equal(t, int64(8), second.(*reader).SnapshotID())
}

func TestRESTCatalogClassifiesFailures(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	_, err := (&RESTCatalog{BaseURL: server.URL}).LoadTable(context.Background(), "analytics", "missing")
	require.ErrorIs(t, err, ErrCatalogNotFound)

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{}"))
	}))
	defer bad.Close()
	_, err = (&RESTCatalog{BaseURL: bad.URL}).LoadTable(context.Background(), "analytics", "orders")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrInvalidMetadata))
}

func TestPruneTasksRemovesImpossibleFiles(t *testing.T) {
	tasks := []ScanTask{
		{SnapshotID: "7", Manifest: "a", DataFiles: []string{"region=us/file.parquet"}},
		{SnapshotID: "7", Manifest: "b", DataFiles: []string{"region=eu/file.parquet"}},
	}
	pruned := PruneTasks(tasks, func(task ScanTask) bool {
		return len(task.DataFiles) > 0 && task.DataFiles[0] == "region=us/file.parquet"
	})
	require.Len(t, pruned, 1)
	require.Equal(t, "a", pruned[0].Manifest)
}

type fakeCatalog struct{ metadata TableMetadata }

func (f fakeCatalog) LoadTable(context.Context, string, string) (TableMetadata, error) {
	return f.metadata, nil
}

type mutableCatalog struct{ metadata TableMetadata }

func (c *mutableCatalog) LoadTable(context.Context, string, string) (TableMetadata, error) {
	return c.metadata, nil
}

type icebergFixtureStore struct{ data []byte }

func (s icebergFixtureStore) Size(context.Context, string) (int64, error) {
	return int64(len(s.data)), nil
}

func (s icebergFixtureStore) ReadRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	return s.data[offset : offset+length], nil
}
