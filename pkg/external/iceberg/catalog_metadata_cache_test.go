// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestCatalogMetadataCacheReusesFreshMetadataAndRefreshesAfterTTL(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	provider := &countingCatalogProvider{metadata: validTableMetadata(101)}
	cache := NewCatalogMetadataCacheWithTTL(time.Minute)
	clock := time.Date(2026, 12, 24, 17, 0, 0, 0, time.UTC)
	cache.now = func() time.Time { return clock }

	metadata, err := cache.Load(context.Background(), provider, identity)
	require.NoError(t, err)
	require.Equal(t, int64(101), metadata.CurrentSnapshot)
	require.Equal(t, 1, provider.loads)

	provider.metadata = validTableMetadata(102)
	metadata, err = cache.Load(context.Background(), provider, identity)
	require.NoError(t, err)
	require.Equal(t, int64(101), metadata.CurrentSnapshot)
	require.Equal(t, 1, provider.loads)

	clock = clock.Add(2 * time.Minute)
	metadata, err = cache.Load(context.Background(), provider, identity)
	require.NoError(t, err)
	require.Equal(t, int64(102), metadata.CurrentSnapshot)
	require.Equal(t, 2, provider.loads)
}

func TestCatalogMetadataCacheFailsClosedWhenRefreshFails(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	provider := &countingCatalogProvider{metadata: validTableMetadata(101)}
	cache := NewCatalogMetadataCacheWithTTL(time.Minute)
	clock := time.Date(2026, 12, 24, 17, 0, 0, 0, time.UTC)
	cache.now = func() time.Time { return clock }
	_, err = cache.Load(context.Background(), provider, identity)
	require.NoError(t, err)

	provider.err = errors.New("catalog unavailable")
	clock = clock.Add(2 * time.Minute)
	_, err = cache.Load(context.Background(), provider, identity)
	require.ErrorIs(t, err, provider.err)

	// Explicit refresh must not expose the stale snapshot after a failed load.
	_, err = cache.Refresh(context.Background(), provider, identity)
	require.ErrorIs(t, err, provider.err)
	provider.err = nil
	provider.metadata = validTableMetadata(103)
	metadata, err := cache.Load(context.Background(), provider, identity)
	require.NoError(t, err)
	require.Equal(t, int64(103), metadata.CurrentSnapshot)
}

func TestCatalogMetadataCacheInvalidatesCatalogByUUID(t *testing.T) {
	first, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	second, err := external.NewCatalogIdentity("catalog-1", []string{"sales"}, "returns")
	require.NoError(t, err)
	provider := &countingCatalogProvider{metadata: validTableMetadata(101)}
	cache := NewCatalogMetadataCache()
	_, err = cache.Load(context.Background(), provider, first)
	require.NoError(t, err)
	_, err = cache.Load(context.Background(), provider, second)
	require.NoError(t, err)
	cache.InvalidateCatalog("catalog-1")
	provider.metadata = validTableMetadata(102)
	_, err = cache.Load(context.Background(), provider, first)
	require.NoError(t, err)
	require.Equal(t, 3, provider.loads)
}

type countingCatalogProvider struct {
	metadata TableMetadata
	loads    int
	err      error
}

func (p *countingCatalogProvider) LoadTablePath(context.Context, []string, string) (TableMetadata, error) {
	p.loads++
	if p.err != nil {
		return TableMetadata{}, p.err
	}
	return cloneTableMetadata(p.metadata), nil
}

func (p *countingCatalogProvider) ListNamespaces(context.Context) ([][]string, error) {
	return nil, nil
}

func (p *countingCatalogProvider) ListTables(context.Context, []string) ([]TableIdentifier, error) {
	return nil, nil
}

func validTableMetadata(snapshot int64) TableMetadata {
	return TableMetadata{
		MetadataLocation: "metadata.json", CurrentSchemaID: 1,
		Schemas:         []Schema{{SchemaID: 1, Fields: []Field{{ID: 1, Name: "id", Type: "long"}}}},
		CurrentSnapshot: snapshot, Snapshots: []Snapshot{{SnapshotID: snapshot, ManifestList: "manifest"}},
	}
}
