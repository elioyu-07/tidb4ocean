// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/stretchr/testify/require"
)

func TestProviderUsesPinnedContextWithoutReloadingCatalog(t *testing.T) {
	catalog := &countingCatalog{metadata: TableMetadata{
		CurrentSchemaID: 0,
		Schemas:         []Schema{{SchemaID: 0, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
		CurrentSnapshot: 200,
		Snapshots:       []Snapshot{{SnapshotID: 200, ManifestList: "manifest-200"}},
		ManifestLists:   map[int64]string{200: "manifest-200"},
	}}
	provider := &Provider{
		Catalog:   catalog,
		Namespace: "analytics",
		Table:     "orders",
		Manifests: JSONManifestLoader{Load: func(_ context.Context, path string) ([]string, error) {
			if path == "manifest-101" {
				return []string{"manifest-file-101"}, nil
			}
			return []string{"file-" + path + ".parquet"}, nil
		}},
	}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 7, SchemaFingerprint: "schema-v7",
		SchemaColumns:    []string{"region", "id"},
		MetadataLocation: "metadata-101.json", SnapshotID: 101, ManifestList: "manifest-101",
		Provider: "iceberg-rest", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)

	batchReader, err := provider.NewReaderWithContext(context.Background(), objectContext)
	require.NoError(t, err)
	reader := batchReader.(*reader)
	require.Equal(t, int64(0), catalog.loads)
	require.Equal(t, int64(101), reader.SnapshotID())
	require.Equal(t, []ScanTask{{SnapshotID: "101", Manifest: "manifest-file-101", DataFiles: []string{"file-manifest-file-101.parquet"}}}, reader.Tasks())
}

func TestProviderPassesPinnedSchemaToMetadataManifestLoader(t *testing.T) {
	loader := &metadataAwareManifestLoader{}
	provider := &Provider{Namespace: "analytics", Table: "orders", Manifests: loader}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 7, SchemaFingerprint: "schema-v7",
		SchemaColumns: []string{"id"}, SchemaFieldIDs: []int{42},
		MetadataLocation: "metadata-101.json", SnapshotID: 101, ManifestList: "manifest-101",
		Provider: "iceberg-rest", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)

	_, err = provider.NewReaderWithContext(context.Background(), objectContext)
	require.NoError(t, err)
	require.True(t, loader.called)
	require.Equal(t, "id", loader.schema.Fields[0].Name)
	require.Equal(t, 42, loader.schema.Fields[0].ID)
}

func TestProviderRejectsPinnedContextIdentityMismatch(t *testing.T) {
	provider := &Provider{Namespace: "analytics", Table: "orders"}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"sales"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 1, ManifestList: "manifest.avro", Provider: "iceberg-rest",
	})
	require.NoError(t, err)

	_, err = provider.NewReaderWithContext(context.Background(), objectContext)
	require.ErrorIs(t, err, external.ErrExternalObjectContextMismatch)
}

func TestProviderPinnedContextRejectsInvalidSnapshotBeforeOpeningReader(t *testing.T) {
	provider := &Provider{Namespace: "analytics", Table: "orders"}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext := external.ExternalObjectContext{
		Identity: identity, VirtualObjectID: identity.VirtualObjectID(), DatabaseName: identity.NamespaceKey(),
		SchemaID: 1, SchemaFingerprint: "schema-v1", MetadataLocation: "metadata.json",
		SnapshotID: 0, ManifestList: "manifest.avro", Provider: "iceberg-rest",
	}
	_, err := provider.NewReaderWithContext(context.Background(), objectContext)
	require.ErrorIs(t, err, external.ErrExternalObjectContextInvalid)
}

type countingCatalog struct {
	metadata TableMetadata
	loads    int64
}

type metadataAwareManifestLoader struct {
	called bool
	schema Schema
}

func (l *metadataAwareManifestLoader) Plan(context.Context, int64, string) ([]ScanTask, error) {
	return []ScanTask{{SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"file.parquet"}}}, nil
}

func (l *metadataAwareManifestLoader) PlanWithMetadata(_ context.Context, _ int64, _ string, metadata TableMetadata) ([]ScanTask, error) {
	l.called = true
	l.schema, _ = metadata.CurrentSchema()
	return []ScanTask{{SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"file.parquet"}}}, nil
}

func (c *countingCatalog) LoadTable(context.Context, string, string) (TableMetadata, error) {
	c.loads++
	return c.metadata, nil
}

func mustPinnedIdentity(t *testing.T, catalog string, namespace []string, table string) external.CatalogIdentity {
	t.Helper()
	identity, err := external.NewCatalogIdentity(catalog, namespace, table)
	require.NoError(t, err)
	return identity
}

var _ external.TableProvider = (*Provider)(nil)
var _ external.PinnedTableProvider = (*Provider)(nil)
var _ external.RowCountProvider = (*Provider)(nil)

func TestProviderPlansStableFileSplitsFromPinnedContext(t *testing.T) {
	provider := &Provider{
		Namespace: "analytics",
		Table:     "orders",
		Manifests: JSONManifestLoader{Load: func(_ context.Context, path string) ([]string, error) {
			if path == "manifest-101" {
				return []string{"manifest-file"}, nil
			}
			return []string{"file-a.parquet", "file-b.parquet"}, nil
		}},
	}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 7, SchemaFingerprint: "schema-v7",
		SchemaColumns:    []string{"region", "id"},
		MetadataLocation: "metadata-101.json", SnapshotID: 101, ManifestList: "manifest-101",
		Provider: "iceberg-rest", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	snapshot, splits, _, err := provider.PlanParallelScan(context.Background(), objectContext)
	require.NoError(t, err)
	require.Equal(t, "101", snapshot.SnapshotID)
	require.Len(t, splits, 2)
	require.NotEqual(t, splits[0].SplitID, splits[1].SplitID)
	require.Equal(t, splits[0].SnapshotID, splits[1].SnapshotID)
	require.Equal(t, "file", splits[0].Range.Kind())
}

func TestProviderRowCountUsesPinnedManifestRecordCounts(t *testing.T) {
	provider := &Provider{
		Namespace: "analytics",
		Table:     "orders",
		Manifests: staticManifestLoader{tasks: []ScanTask{{SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"a.parquet"}, RecordCount: 7, RecordCountKnown: true}, {SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"b.parquet"}, RecordCount: 5, RecordCountKnown: true}}},
	}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "iceberg-rest",
	})
	require.NoError(t, err)
	count, exact, err := provider.RowCount(context.Background(), objectContext)
	require.NoError(t, err)
	require.True(t, exact)
	require.Equal(t, int64(12), count)
}

func TestProviderRowCountFallsBackWhenManifestCountUnknown(t *testing.T) {
	provider := &Provider{
		Namespace: "analytics",
		Table:     "orders",
		Manifests: staticManifestLoader{tasks: []ScanTask{{SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"a.parquet"}}}},
	}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "iceberg-rest",
	})
	require.NoError(t, err)
	count, exact, err := provider.RowCount(context.Background(), objectContext)
	require.NoError(t, err)
	require.False(t, exact)
	require.Zero(t, count)
}

type staticManifestLoader struct{ tasks []ScanTask }

func (l staticManifestLoader) Plan(context.Context, int64, string) ([]ScanTask, error) {
	return append([]ScanTask(nil), l.tasks...), nil
}

func TestParsePartitionPredicatesFromNegotiatedFilter(t *testing.T) {
	predicates := parsePartitionPredicates("region = 'us' AND id >= 100 AND deleted_at IS NULL")
	require.Len(t, predicates, 3)
	require.Equal(t, PartitionPredicate{Column: "region", Operation: "equal", Value: "us"}, predicates[0])
	require.Equal(t, PartitionPredicate{Column: "id", Operation: "greater_equal", Value: int64(100)}, predicates[1])
	require.Equal(t, PartitionPredicate{Column: "deleted_at", Operation: "is_null", Value: nil}, predicates[2])
}

func TestProviderCapabilitiesIncludeSafeFilterAndMetadataPruning(t *testing.T) {
	provider := &Provider{}
	caps, err := provider.Capabilities(context.Background(), external.ExternalObjectContext{})
	require.NoError(t, err)
	require.True(t, caps.Supports(external.CapabilityProjection))
	require.True(t, caps.Supports(external.CapabilityFilter))
	require.True(t, caps.Supports(external.CapabilityLimit))
	require.True(t, caps.Supports(external.CapabilityMetadataPruning))
	require.True(t, caps.Supports(external.CapabilityJoinKeyCollection))
	require.True(t, caps.SupportsFilterOperation(external.FilterGreaterEqual))
	require.True(t, caps.SupportsFilterOperation(external.FilterIsNull))
	require.True(t, caps.SupportsMetadataOperation(external.MetadataRowGroup))
}

func TestMetadataPredicatesFromFilterUsesPinnedSchemaColumns(t *testing.T) {
	predicates := metadataPredicatesFromFilter("e.id >= 50000 AND payload IS NOT NULL", []string{"id", "payload"})
	require.Equal(t, []externalparquet.MetadataPredicate{
		{Column: 0, Operation: externalparquet.PredicateGreaterEqual, Value: int64(50000)},
		{Column: 1, Operation: externalparquet.PredicateIsNotNull},
	}, predicates)
}

func TestMetadataPredicatesFromPlannerColumnOrdinalWithoutSchema(t *testing.T) {
	predicates := metadataPredicatesFromFilter("Column#0 >= 50000", nil)
	require.Equal(t, []externalparquet.MetadataPredicate{{Column: 0, Operation: externalparquet.PredicateGreaterEqual, Value: int64(50000)}}, predicates)
}

type predicateManifestLoader struct{}

func (predicateManifestLoader) Plan(context.Context, int64, string) ([]ScanTask, error) {
	return []ScanTask{
		{SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"us.parquet"}, PartitionValues: map[string]any{"region": "us"}},
		{SnapshotID: "101", Manifest: "manifest", DataFiles: []string{"eu.parquet"}, PartitionValues: map[string]any{"region": "eu"}},
	}, nil
}

func TestPlanParallelScanWithPushdownPrunesPinnedManifestTasks(t *testing.T) {
	provider := &Provider{Namespace: "analytics", Table: "orders", Manifests: predicateManifestLoader{}}
	identity := mustPinnedIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 7, SchemaFingerprint: "schema-v7",
		SchemaColumns:    []string{"region", "id"},
		MetadataLocation: "metadata-101.json", SnapshotID: 101, ManifestList: "manifest-101",
		Provider: "iceberg-rest", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	_, splits, factory, err := provider.PlanParallelScanWithPushdown(context.Background(), objectContext, external.NegotiatedPushdown{AcceptedFilter: "region = 'us'", AcceptedLimit: 100, LimitAccepted: true})
	require.NoError(t, err)
	require.Len(t, splits, 1)
	require.Equal(t, "us.parquet", splits[0].Range.(externalscan.FileRange).Path)
	readerFactory, ok := factory.(icebergSplitReaderFactory)
	require.True(t, ok)
	require.Equal(t, []externalparquet.MetadataPredicate{{Column: 0, Operation: externalparquet.PredicateEqual, Value: "us"}}, readerFactory.rowGroupPredicates)
	require.Equal(t, readerFactory.rowGroupPredicates, readerFactory.columnarPredicates)
	// A stale combined request must not truncate before columnar filtering.
	require.Zero(t, readerFactory.limit)

	_, _, factory, err = provider.PlanParallelScanWithPushdown(context.Background(), objectContext, external.NegotiatedPushdown{AcceptedLimit: 100, LimitAccepted: true})
	require.NoError(t, err)
	require.Equal(t, int64(100), factory.(icebergSplitReaderFactory).limit)
}

func TestIcebergColumnarSplitDeliveryIdentity(t *testing.T) {
	ctx := context.Background()
	split := externalscan.ScanSplit{SplitID: "part-1", SnapshotID: "101", SchemaFingerprint: "v7"}
	for _, tc := range []struct {
		name, snapshot, schema string
		wantErr                error
	}{
		{"snapshot only", "101", "", nil},
		{"matching", "101", "v7", nil},
		{"wrong snapshot", "102", "v7", externalscan.ErrSnapshotMismatch},
		{"wrong schema", "101", "v8", externalscan.ErrSchemaMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := external.MockProvider{Batches: []external.ExternalBatch{{Columnar: &external.ColumnarBatch{
				SnapshotID: tc.snapshot, SchemaFingerprint: tc.schema, RowCount: 1,
				TypedColumns: []external.ColumnVector{external.NewInt64ColumnVector([]int64{123}, nil)},
			}}}}
			source, err := provider.NewReader(ctx, nil)
			require.NoError(t, err)
			reader := parquetSplitReader{reader: source, split: split}
			require.NoError(t, reader.Open(ctx, split))
			defer func() { require.NoError(t, reader.Close()) }()
			got, err := reader.Next(ctx)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, got.Rows)
				return
			}
			require.NoError(t, err)
			b := got.Rows.(*external.ColumnarBatch)
			defer b.Release()
			require.NoError(t, b.Validate())
			require.Equal(t, split.SnapshotID, b.SnapshotID)
			require.Equal(t, split.SchemaFingerprint, b.SchemaFingerprint)
		})
	}
}
