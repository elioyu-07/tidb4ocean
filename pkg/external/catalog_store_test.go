// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

func TestPersistentCatalogRegistryPersistsAndReloadsDescriptor(t *testing.T) {
	store := NewMemoryCatalogStore()
	registry := NewPersistentCatalogRegistry(store)
	descriptor := mustStoredCatalog(t, "lake", "catalog-1")
	require.NoError(t, registry.Create(context.Background(), descriptor))

	// Rebuilding the registry over the same store models a process restart.
	reloaded := NewPersistentCatalogRegistry(store)
	loaded, err := reloaded.Get(context.Background(), "lake")
	require.NoError(t, err)
	require.Equal(t, descriptor, loaded)
	require.Equal(t, int64(1), loaded.Version)
}

func TestPersistentCatalogRegistryRejectsDuplicateAndUsesOptimisticVersion(t *testing.T) {
	store := NewMemoryCatalogStore()
	registry := NewPersistentCatalogRegistry(store)
	descriptor := mustStoredCatalog(t, "lake", "catalog-1")
	require.NoError(t, registry.Create(context.Background(), descriptor))
	require.ErrorIs(t, registry.Create(context.Background(), descriptor), ErrCatalogAlreadyExists)

	stale := descriptor
	stale.Owner = "bob"
	stale.Version = 0
	require.ErrorIs(t, registry.Update(context.Background(), stale), ErrCatalogVersionConflict)

	updated := descriptor
	updated.Owner = "alice"
	require.NoError(t, registry.Update(context.Background(), updated))
	loaded, err := registry.Get(context.Background(), descriptor.Name)
	require.NoError(t, err)
	require.Equal(t, "alice", loaded.Owner)
	require.Equal(t, int64(2), loaded.Version)
}

func TestPersistentCatalogRegistryDropInvalidatesOnlyLocalCache(t *testing.T) {
	store := NewMemoryCatalogStore()
	invalidator := &recordingInvalidator{}
	registry := NewPersistentCatalogRegistry(store)
	registry.CacheInvalidator = invalidator
	descriptor := mustStoredCatalog(t, "lake", "catalog-1")
	require.NoError(t, registry.Create(context.Background(), descriptor))
	require.NoError(t, registry.Drop(context.Background(), descriptor.Name))
	require.Equal(t, []string{"catalog-1"}, invalidator.catalogs)
	_, err := registry.Get(context.Background(), descriptor.Name)
	require.ErrorIs(t, err, ErrCatalogNotFound)
	// A second drop cannot invoke a remote operation or invalidation.
	require.ErrorIs(t, registry.Drop(context.Background(), descriptor.Name), ErrCatalogNotFound)
	require.Equal(t, []string{"catalog-1"}, invalidator.catalogs)
}

func TestPersistentCatalogRegistryListsStableNameOrderAndNoSecrets(t *testing.T) {
	store := NewMemoryCatalogStore()
	registry := NewPersistentCatalogRegistry(store)
	first := mustStoredCatalog(t, "zeta", "catalog-z")
	first.Owner = "owner-z"
	first.CredentialProfile = "credential-z"
	second := mustStoredCatalog(t, "alpha", "catalog-a")
	require.NoError(t, registry.Create(context.Background(), first))
	require.NoError(t, registry.Create(context.Background(), second))
	catalogs, err := registry.List(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"alpha", "zeta"}, []string{catalogs[0].Name, catalogs[1].Name})
	encoded, err := json.Marshal(catalogs)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "secret")
	require.NotContains(t, string(encoded), "access_key")
}

func TestSQLCatalogStoreAdaptsSecretFreeRowsAndVersionChecks(t *testing.T) {
	backend := newMemoryCatalogRowBackend()
	store := &SQLCatalogStore{Backend: backend}
	descriptor := mustStoredCatalog(t, "lake", "catalog-1")
	require.NoError(t, store.Create(context.Background(), descriptor))
	require.Equal(t, descriptor, backend.rows[descriptor.Name].descriptor())

	loaded, err := store.Get(context.Background(), descriptor.Name)
	require.NoError(t, err)
	require.Equal(t, descriptor, loaded)
	loaded.Owner = "alice"
	require.NoError(t, store.Update(context.Background(), loaded))
	loaded, err = store.Get(context.Background(), descriptor.Name)
	require.NoError(t, err)
	require.Equal(t, int64(2), loaded.Version)
	require.Equal(t, "alice", loaded.Owner)

	stale := loaded
	stale.Version = 1
	require.ErrorIs(t, store.Update(context.Background(), stale), ErrCatalogVersionConflict)
	encoded, err := json.Marshal(backend.rows[descriptor.Name])
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "secret")
}

func TestSQLCatalogStoreFailsClosedWithoutBackend(t *testing.T) {
	_, err := (&SQLCatalogStore{}).Get(context.Background(), "lake")
	require.ErrorIs(t, err, ErrCatalogResolverNotReady)
	registry := NewPersistentCatalogRegistryFromExecutor(nil)
	_, err = registry.Get(context.Background(), "lake")
	require.ErrorIs(t, err, ErrCatalogResolverNotReady)
}

func TestExternalCatalogTableDDLContainsOnlyReferences(t *testing.T) {
	require.Contains(t, CreateExternalCatalogTable, "PRIMARY KEY (name)")
	require.Contains(t, CreateExternalCatalogTable, "UNIQUE KEY uuid")
	require.Contains(t, CreateExternalCatalogTable, "credential_profile")
	require.NotContains(t, CreateExternalCatalogTable, "secret")
	require.NotContains(t, CreateExternalCatalogTable, "endpoint")
	require.NotContains(t, CreateExternalCatalogTable, "warehouse")
}

func TestRestrictedSQLCatalogRowBackendUsesParameterizedSystemTableSQL(t *testing.T) {
	fake := &recordingRestrictedExecutor{rows: []chunk.Row{
		chunk.MutRowFromValues("lake", "catalog-1", "iceberg-rest", "credential-lake", "alice", int64(1)).ToRow(),
	}}
	backend := &RestrictedSQLCatalogRowBackend{Executor: fake}
	row, err := backend.GetCatalogRow(context.Background(), "lake")
	require.NoError(t, err)
	require.Equal(t, CatalogRow{Name: "lake", UUID: "catalog-1", Provider: "iceberg-rest", CredentialProfile: "credential-lake", Owner: "alice", Version: 1}, row)
	require.Len(t, fake.calls, 1)
	require.Contains(t, fake.calls[0], "FROM mysql.tidb_external_catalog")
	require.Contains(t, fake.calls[0], "WHERE name = %?")
	require.NotContains(t, fake.calls[0], "lake")
}

type recordingInvalidator struct{ catalogs []string }

func (r *recordingInvalidator) InvalidateCatalog(uuid string) { r.catalogs = append(r.catalogs, uuid) }

func mustStoredCatalog(t *testing.T, name, uuid string) ExternalCatalogDescriptor {
	t.Helper()
	descriptor, err := NewExternalCatalogDescriptor(name, uuid, "iceberg-rest", "credential-lake")
	require.NoError(t, err)
	return descriptor
}

type memoryCatalogRowBackend struct{ rows map[string]CatalogRow }

func newMemoryCatalogRowBackend() *memoryCatalogRowBackend {
	return &memoryCatalogRowBackend{rows: make(map[string]CatalogRow)}
}

func (b *memoryCatalogRowBackend) InsertCatalogRow(_ context.Context, row CatalogRow) error {
	if _, ok := b.rows[row.Name]; ok {
		return ErrCatalogAlreadyExists
	}
	b.rows[row.Name] = row
	return nil
}

func (b *memoryCatalogRowBackend) GetCatalogRow(_ context.Context, name string) (CatalogRow, error) {
	row, ok := b.rows[name]
	if !ok {
		return CatalogRow{}, ErrCatalogNotFound
	}
	return row, nil
}

func (b *memoryCatalogRowBackend) UpdateCatalogRow(_ context.Context, row CatalogRow) error {
	current, err := b.GetCatalogRow(context.Background(), row.Name)
	if err != nil {
		return err
	}
	if row.Version != current.Version+1 {
		return ErrCatalogVersionConflict
	}
	b.rows[row.Name] = row
	return nil
}

func (b *memoryCatalogRowBackend) DeleteCatalogRow(_ context.Context, name string) (CatalogRow, error) {
	row, err := b.GetCatalogRow(context.Background(), name)
	if err != nil {
		return CatalogRow{}, err
	}
	delete(b.rows, name)
	return row, nil
}

func (b *memoryCatalogRowBackend) ListCatalogRows(context.Context) ([]CatalogRow, error) {
	rows := make([]CatalogRow, 0, len(b.rows))
	for _, row := range b.rows {
		rows = append(rows, row)
	}
	return rows, nil
}

func (r CatalogRow) descriptor() ExternalCatalogDescriptor {
	return ExternalCatalogDescriptor{Name: r.Name, UUID: r.UUID, Provider: r.Provider, CredentialProfile: r.CredentialProfile, Owner: r.Owner, Version: r.Version}
}

type recordingRestrictedExecutor struct {
	calls []string
	rows  []chunk.Row
}

func (e *recordingRestrictedExecutor) ParseWithParams(context.Context, string, ...any) (ast.StmtNode, error) {
	return nil, nil
}

func (e *recordingRestrictedExecutor) ExecRestrictedStmt(context.Context, ast.StmtNode, ...sqlexec.OptionFuncAlias) ([]chunk.Row, []*resolve.ResultField, error) {
	return nil, nil, nil
}

func (e *recordingRestrictedExecutor) ExecRestrictedSQL(_ context.Context, _ []sqlexec.OptionFuncAlias, sql string, _ ...any) ([]chunk.Row, []*resolve.ResultField, error) {
	e.calls = append(e.calls, sql)
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sql)), "SELECT") {
		return e.rows, nil, nil
	}
	return nil, nil, nil
}
