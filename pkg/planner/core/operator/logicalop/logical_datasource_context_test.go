// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package logicalop

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestDataSourceBindsResolvedExternalTableContext(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	resolved := external.ResolvedExternalTable{
		Catalog:         mustLogicalCatalog(t),
		Identity:        identity,
		LogicalDatabase: identity.NamespaceKey(),
		VirtualObjectID: identity.VirtualObjectID(),
	}
	ds := &DataSource{TableInfo: &model.TableInfo{IsExternal: true}}
	require.NoError(t, ds.BindResolvedExternalTable(resolved, external.ExternalObjectContextInput{
		SchemaID: 1, SchemaFingerprint: "schema-v1", MetadataLocation: "metadata.json",
		SnapshotID: 101, ManifestList: "manifest-101",
	}))
	require.NotNil(t, ds.ExternalObjectContext)
	require.Equal(t, int64(101), ds.ExternalObjectContext.SnapshotID)
	require.Equal(t, resolved.VirtualObjectID, ds.ExternalObjectContext.VirtualObjectID)
}

func TestDataSourceRejectsContextForNativeTable(t *testing.T) {
	ds := &DataSource{TableInfo: &model.TableInfo{IsExternal: false}}
	_, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	resolved := external.ResolvedExternalTable{Catalog: mustLogicalCatalog(t)}
	require.ErrorIs(t, ds.BindResolvedExternalTable(resolved, external.ExternalObjectContextInput{}), external.ErrInvalidCatalogReference)
}

func TestDataSourceResolvesContextThroughStatementHook(t *testing.T) {
	ctx := mock.NewContext()
	ctx.SetValue(external.CatalogStatementResolverKey{}, statementResolverForTest{})
	ds := (&DataSource{TableInfo: &model.TableInfo{IsExternal: true}}).Init(ctx, 0)
	require.NoError(t, ds.BindExternalObjectContextFromStatementHook())
	require.NotNil(t, ds.ExternalObjectContext)
	require.Equal(t, int64(101), ds.ExternalObjectContext.SnapshotID)
}

type statementResolverForTest struct{}

func (statementResolverForTest) ResolveExternalTable(context.Context, *model.TableInfo) (external.ResolvedExternalTable, external.ExternalObjectContextInput, error) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	catalog, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	return external.ResolvedExternalTable{
			Catalog: catalog, Identity: identity, LogicalDatabase: identity.NamespaceKey(), VirtualObjectID: identity.VirtualObjectID(),
		}, external.ExternalObjectContextInput{
			SchemaID: 1, SchemaFingerprint: "schema-v1", MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101",
		}, nil
}

func mustLogicalCatalog(t *testing.T) external.ExternalCatalogDescriptor {
	t.Helper()
	catalog, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	require.NoError(t, err)
	return catalog
}
