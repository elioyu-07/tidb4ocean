// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestProviderBuildsContextInputFromOnePinnedMetadataLoad(t *testing.T) {
	catalog := &countingCatalog{metadata: TableMetadata{
		MetadataLocation: "s3://warehouse/orders/metadata-101.json",
		CurrentSchemaID:  7,
		Schemas: []Schema{{SchemaID: 7, Fields: []Field{
			{ID: 1, Name: "id", Required: true, Type: "long"},
			{ID: 2, Name: "amount", Required: false, Type: "double"},
		}}},
		CurrentSnapshot: 101,
		Snapshots:       []Snapshot{{SnapshotID: 101, ManifestList: "manifest-101"}},
		ManifestLists:   map[int64]string{101: "manifest-101"},
	}}
	provider := &Provider{Catalog: catalog, Namespace: "analytics", Table: "orders"}
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)

	input, err := provider.ResolveContextInput(context.Background(), identity)
	require.NoError(t, err)
	require.Equal(t, "s3://warehouse/orders/metadata-101.json", input.MetadataLocation)
	require.Equal(t, int64(101), input.SnapshotID)
	require.Equal(t, "manifest-101", input.ManifestList)
	require.Equal(t, []string{"id", "amount"}, input.SchemaColumns)
	require.Equal(t, []int{1, 2}, input.SchemaFieldIDs)
	require.NotEmpty(t, input.SchemaFingerprint)
	require.Equal(t, int64(1), catalog.loads)

	resolved := external.ResolvedExternalTable{
		Catalog:         external.ExternalCatalogDescriptor{Name: "lake", UUID: "catalog-1", Provider: "iceberg-rest", CredentialProfile: "cred-lake"},
		Identity:        identity,
		LogicalDatabase: identity.NamespaceKey(),
		VirtualObjectID: identity.VirtualObjectID(),
	}
	objectContext, err := external.NewExternalObjectContextFromResolvedTable(resolved, input)
	require.NoError(t, err)

	// A later Catalog update must not affect the context or reader created from
	// this statement-start metadata.
	catalog.metadata.CurrentSnapshot = 102
	catalog.metadata.Snapshots = []Snapshot{{SnapshotID: 102, ManifestList: "manifest-102"}}
	catalog.metadata.ManifestLists = map[int64]string{102: "manifest-102"}
	batchReader, err := provider.NewReaderWithContext(context.Background(), objectContext)
	require.NoError(t, err)
	require.Equal(t, int64(101), batchReader.(*reader).SnapshotID())
	require.Equal(t, int64(1), catalog.loads)
}

func TestProviderContextInputRejectsDifferentIdentity(t *testing.T) {
	provider := &Provider{Catalog: &countingCatalog{}, Namespace: "analytics", Table: "orders"}
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"sales"}, "orders")
	require.NoError(t, err)
	_, err = provider.ResolveContextInput(context.Background(), identity)
	require.ErrorIs(t, err, external.ErrExternalObjectContextMismatch)
}
