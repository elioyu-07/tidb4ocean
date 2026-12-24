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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRESTCatalogLoadsConfigPrefixAndPaginatesNamespaces(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			require.Equal(t, http.MethodGet, r.Method)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"defaults":  map[string]string{"prefix": "tenant-a"},
				"overrides": map[string]string{},
			})
		case "/v1/tenant-a/namespaces":
			require.Equal(t, http.MethodGet, r.Method)
			if r.URL.Query().Get("page-token") == "next" {
				_ = json.NewEncoder(w).Encode(map[string]any{"namespaces": [][]string{{"inventory"}}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"namespaces":      [][]string{{"analytics"}, {"sales", "europe"}},
				"next-page-token": "next",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	catalog := &RESTCatalog{BaseURL: server.URL}
	require.NoError(t, catalog.LoadConfig(context.Background()))
	namespaces, err := catalog.ListNamespaces(context.Background())
	require.NoError(t, err)
	require.Equal(t, [][]string{{"analytics"}, {"sales", "europe"}, {"inventory"}}, namespaces)
}

func TestRESTCatalogListsTablesForMultiLevelNamespace(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/tenant-a/namespaces/analytics.sales/tables", r.URL.Path)
		if r.URL.Query().Get("page-token") == "next" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"identifiers": []map[string]any{{"namespace": []string{"analytics", "sales"}, "name": "returns"}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"identifiers":     []map[string]any{{"namespace": []string{"analytics", "sales"}, "name": "orders"}},
			"next-page-token": "next",
		})
	}))
	defer server.Close()

	catalog := &RESTCatalog{BaseURL: server.URL, Prefix: "tenant-a"}
	tables, err := catalog.ListTables(context.Background(), []string{"analytics", "sales"})
	require.NoError(t, err)
	require.Equal(t, []TableIdentifier{
		{Namespace: []string{"analytics", "sales"}, Name: "orders"},
		{Namespace: []string{"analytics", "sales"}, Name: "returns"},
	}, tables)
}

func TestRESTCatalogLoadsTableWithPrefixAndMetadataLocation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/tenant-a/namespaces/analytics.sales/tables/orders", r.URL.Path)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata-location": "s3://warehouse/orders/metadata-42.json",
			"metadata": map[string]any{
				"current-schema-id":   0,
				"schemas":             []any{map[string]any{"schema-id": 0, "fields": []any{map[string]any{"id": 1, "name": "id", "type": "long"}}}},
				"current-snapshot-id": 42,
				"snapshots":           []any{map[string]any{"snapshot-id": 42, "manifest-list": "manifest-42"}},
			},
		})
	}))
	defer server.Close()

	catalog := &RESTCatalog{BaseURL: server.URL, Prefix: "tenant-a"}
	metadata, err := catalog.LoadTablePath(context.Background(), []string{"analytics", "sales"}, "orders")
	require.NoError(t, err)
	require.Equal(t, "s3://warehouse/orders/metadata-42.json", metadata.MetadataLocation)
	require.Equal(t, int64(42), metadata.CurrentSnapshot)
}

func TestRESTCatalogClassifiesEmptyCurrentSnapshot(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{
				"current-schema-id":   0,
				"schemas":             []any{map[string]any{"schema-id": 0, "fields": []any{}}},
				"current-snapshot-id": -1,
				"snapshots":           []any{},
			},
		})
	}))
	defer server.Close()

	_, err := (&RESTCatalog{BaseURL: server.URL}).LoadTablePath(context.Background(), []string{"analytics"}, "orders")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrEmptyTable))
	require.True(t, errors.Is(err, ErrInvalidMetadata))
}
