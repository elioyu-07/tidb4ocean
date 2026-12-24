// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestCatalogStatementResolverAdapterPinsRESTCatalogTable(t *testing.T) {
	var currentSnapshot atomic.Int64
	currentSnapshot.Store(101)
	var loads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/namespaces/analytics.sales/tables/orders", r.URL.Path)
		require.Equal(t, http.MethodGet, r.Method)
		loads.Add(1)
		snapshot := currentSnapshot.Load()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata-location": "s3://warehouse/orders/metadata.json",
			"metadata": map[string]any{
				"current-schema-id": 7,
				"schemas": []any{map[string]any{
					"schema-id": 7,
					"fields":    []any{map[string]any{"id": 1, "name": "id", "required": true, "type": "long"}},
				}},
				"current-snapshot-id": snapshot,
				"snapshots":           []any{map[string]any{"snapshot-id": snapshot, "manifest-list": "manifest.avro"}},
			},
		})
	}))
	defer server.Close()

	registry := external.NewMemoryCatalogRegistry()
	descriptor, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	require.NoError(t, err)
	require.NoError(t, registry.Put(descriptor))
	authorizer := external.NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", descriptor)
	identity, err := external.NewCatalogIdentity(descriptor.UUID, []string{"analytics", "sales"}, "orders")
	require.NoError(t, err)
	authorizer.GrantSelect("alice", identity)

	adapter := NewCatalogStatementResolverAdapter(
		external.NewCatalogResolver(registry, authorizer),
		func(context.Context, external.ExternalCatalogDescriptor) (CatalogProvider, error) {
			return &RESTCatalog{BaseURL: server.URL}, nil
		},
	)
	adapter.Principal = "alice"
	adapter.MetadataCache = NewCatalogMetadataCache()

	resolved, input, err := adapter.ResolveExternalTable(context.Background(), &model.TableInfo{
		IsExternal:             true,
		ExternalCatalogProfile: "lake",
		ExternalNamespace:      "analytics.sales",
		ExternalTableName:      "orders",
	})
	require.NoError(t, err)
	require.Equal(t, identity, resolved.Identity)
	require.Equal(t, identity.NamespaceKey(), resolved.LogicalDatabase)
	require.Equal(t, 7, input.SchemaID)
	require.NotEmpty(t, input.SchemaFingerprint)
	require.Equal(t, "s3://warehouse/orders/metadata.json", input.MetadataLocation)
	require.Equal(t, int64(101), input.SnapshotID)
	require.Equal(t, "manifest.avro", input.ManifestList)

	// A later remote commit must not change a context resolved within the
	// cache freshness window.
	currentSnapshot.Store(102)
	_, secondInput, err := adapter.ResolveExternalTable(context.Background(), &model.TableInfo{
		IsExternal: true, ExternalCatalogProfile: "lake", ExternalNamespace: "analytics.sales", ExternalTableName: "orders",
	})
	require.NoError(t, err)
	require.Equal(t, int64(101), secondInput.SnapshotID)
	require.Equal(t, int64(1), loads.Load())

	objectContext, err := external.NewExternalObjectContextFromResolvedTable(resolved, input)
	require.NoError(t, err)
	require.Equal(t, descriptor.Provider, objectContext.Provider)
	require.Equal(t, descriptor.CredentialProfile, objectContext.CredentialProfile)
	require.Equal(t, identity.VirtualObjectID(), objectContext.VirtualObjectID)
}

func TestCatalogStatementResolverAdapterUsesSessionDefaultCatalog(t *testing.T) {
	registry := external.NewMemoryCatalogRegistry()
	descriptor, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	require.NoError(t, err)
	require.NoError(t, registry.Put(descriptor))
	authorizer := external.NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", descriptor)
	identity, err := external.NewCatalogIdentity(descriptor.UUID, []string{"analytics"}, "orders")
	require.NoError(t, err)
	authorizer.GrantSelect("alice", identity)

	adapter := NewCatalogStatementResolverAdapter(
		external.NewCatalogResolver(registry, authorizer),
		func(context.Context, external.ExternalCatalogDescriptor) (CatalogProvider, error) {
			return fakeCatalogProvider{metadata: TableMetadata{
				MetadataLocation: "metadata.json", CurrentSchemaID: 1,
				Schemas:         []Schema{{SchemaID: 1, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
				CurrentSnapshot: 1, Snapshots: []Snapshot{{SnapshotID: 1, ManifestList: "manifest"}},
			}}, nil
		},
	)
	adapter.Principal = "alice"
	adapter.Session = external.CatalogSession{DefaultCatalog: "lake"}
	resolved, input, err := adapter.ResolveExternalTable(context.Background(), &model.TableInfo{
		IsExternal:        true,
		ExternalNamespace: "analytics",
		ExternalTableName: "orders",
	})
	require.NoError(t, err)
	require.Equal(t, identity, resolved.Identity)
	require.Equal(t, int64(1), input.SnapshotID)

	resolved, input, err = adapter.ResolveCatalogTable(context.Background(), external.CatalogTableReference{
		Catalog: "lake", Namespace: []string{"analytics"}, Table: "orders", ExplicitCatalog: true,
	})
	require.NoError(t, err)
	require.Equal(t, identity, resolved.Identity)
	require.Equal(t, int64(1), input.SnapshotID)

	materialized, err := adapter.ResolveAndMaterializeCatalogTable(context.Background(), external.CatalogTableReference{
		Catalog: "lake", Namespace: []string{"analytics"}, Table: "orders", ExplicitCatalog: true,
	})
	require.NoError(t, err)
	require.Equal(t, identity.VirtualObjectID(), materialized.VirtualObjectID)
	require.Equal(t, int64(1), materialized.TableInfo.Columns[0].ID)
	require.True(t, materialized.TableInfo.IsExternal)
}

func TestCatalogStatementResolverAdapterFailsClosedOnProviderError(t *testing.T) {
	registry := external.NewMemoryCatalogRegistry()
	descriptor, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	require.NoError(t, err)
	require.NoError(t, registry.Put(descriptor))
	authorizer := external.NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", descriptor)
	identity, err := external.NewCatalogIdentity(descriptor.UUID, []string{"analytics"}, "orders")
	require.NoError(t, err)
	authorizer.GrantSelect("alice", identity)
	adapter := NewCatalogStatementResolverAdapter(
		external.NewCatalogResolver(registry, authorizer),
		func(context.Context, external.ExternalCatalogDescriptor) (CatalogProvider, error) {
			return &RESTCatalog{BaseURL: "http://127.0.0.1:1"}, nil
		},
	)
	adapter.Principal = "alice"
	_, _, err = adapter.ResolveExternalTable(context.Background(), &model.TableInfo{
		IsExternal: true, ExternalCatalogProfile: "lake", ExternalNamespace: "analytics", ExternalTableName: "orders",
	})
	require.ErrorIs(t, err, ErrCatalogUnavailable)
}

func TestParseNamespaceAcceptsReversibleCatalogKey(t *testing.T) {
	segments, err := parseNamespace("9:analytics|5:sales")
	require.NoError(t, err)
	require.Equal(t, []string{"analytics", "sales"}, segments)
}

type fakeCatalogProvider struct{ metadata TableMetadata }

func (f fakeCatalogProvider) LoadTablePath(context.Context, []string, string) (TableMetadata, error) {
	return f.metadata, nil
}

func (f fakeCatalogProvider) SchemaFromMetadata(_ context.Context, metadata TableMetadata) ([]*model.ColumnInfo, error) {
	for _, schema := range metadata.Schemas {
		if schema.SchemaID != metadata.CurrentSchemaID {
			continue
		}
		columns := make([]*model.ColumnInfo, 0, len(schema.Fields))
		for offset, field := range schema.Fields {
			fieldType, err := mapType(field.Type)
			if err != nil {
				return nil, err
			}
			columns = append(columns, &model.ColumnInfo{ID: int64(field.ID), Name: pmodel.NewCIStr(field.Name), Offset: offset, State: model.StatePublic, FieldType: *fieldType})
		}
		return columns, nil
	}
	return nil, ErrInvalidMetadata
}

func (f fakeCatalogProvider) ListNamespaces(context.Context) ([][]string, error) { return nil, nil }

func (f fakeCatalogProvider) ListTables(context.Context, []string) ([]TableIdentifier, error) {
	return nil, nil
}
