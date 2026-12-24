// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestMaterializeExternalTablePreservesIdentityAndFieldIDs(t *testing.T) {
	catalog := mustCatalogDescriptor(t, "lake", "catalog-1")
	identity := mustCatalogIdentity(t, catalog.UUID, []string{"analytics", "sales"}, "orders")
	resolved := ResolvedExternalTable{
		Catalog:         catalog,
		Identity:        identity,
		LogicalDatabase: identity.NamespaceKey(),
		VirtualObjectID: identity.VirtualObjectID(),
	}
	materialized, err := MaterializeExternalTable(resolved, ExternalObjectContextInput{
		SchemaID: 7, SchemaFingerprint: "schema-7", MetadataLocation: "metadata.json",
		SnapshotID: 101, ManifestList: "manifest.avro",
	}, []*model.ColumnInfo{
		{ID: 11, Name: pmodel.NewCIStr("order_id"), FieldType: *types.NewFieldType(mysql.TypeLonglong)},
		{ID: 22, Name: pmodel.NewCIStr("amount"), FieldType: *types.NewFieldType(mysql.TypeDouble)},
	})
	require.NoError(t, err)
	require.Equal(t, identity.VirtualObjectID(), materialized.VirtualObjectID)
	require.Equal(t, identity.VirtualObjectID(), materialized.ObjectContext.VirtualObjectID)
	require.NotZero(t, materialized.TableInfo.ID)
	require.True(t, materialized.TableInfo.IsExternal)
	require.Equal(t, identity.NamespaceKey(), materialized.TableInfo.ExternalNamespace)
	require.Equal(t, int64(11), materialized.TableInfo.Columns[0].ID)
	require.Equal(t, int64(22), materialized.TableInfo.Columns[1].ID)
	require.Equal(t, 0, materialized.TableInfo.Columns[0].Offset)
	require.Equal(t, 1, materialized.TableInfo.Columns[1].Offset)
}

func TestMaterializeExternalTableRejectsDuplicateFields(t *testing.T) {
	catalog := mustCatalogDescriptor(t, "lake", "catalog-1")
	identity := mustCatalogIdentity(t, catalog.UUID, []string{"analytics"}, "orders")
	resolved := ResolvedExternalTable{Catalog: catalog, Identity: identity, LogicalDatabase: identity.NamespaceKey(), VirtualObjectID: identity.VirtualObjectID()}
	_, err := MaterializeExternalTable(resolved, ExternalObjectContextInput{
		SchemaID: 1, SchemaFingerprint: "schema-1", MetadataLocation: "metadata.json", SnapshotID: 1, ManifestList: "manifest.avro",
	}, []*model.ColumnInfo{
		{ID: 1, Name: pmodel.NewCIStr("id"), FieldType: *types.NewFieldType(mysql.TypeLonglong)},
		{ID: 1, Name: pmodel.NewCIStr("other"), FieldType: *types.NewFieldType(mysql.TypeLonglong)},
	})
	require.ErrorIs(t, err, ErrExternalObjectContextInvalid)
}

func TestMaterializedCatalogTableStoreReplacesSessionView(t *testing.T) {
	store := NewMaterializedCatalogTableStore()
	first := MaterializedExternalTable{TableInfo: &model.TableInfo{
		ExternalCatalogProfile: "lake", ExternalNamespace: "9:analytics", ExternalTableName: "orders",
	}}
	second := first
	second.VirtualObjectID = "ext-v1-new"
	require.NoError(t, store.Put(first))
	require.NoError(t, store.Put(second))
	loaded, ok := store.Get("lake", "9:analytics", "orders")
	require.True(t, ok)
	require.Equal(t, "ext-v1-new", loaded.VirtualObjectID)
}
