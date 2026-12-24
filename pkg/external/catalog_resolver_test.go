// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogResolverExplicitCatalogOverridesSessionDefault(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	lakeA := mustCatalogDescriptor(t, "lake-a", "catalog-a")
	lakeB := mustCatalogDescriptor(t, "lake-b", "catalog-b")
	require.NoError(t, registry.Put(lakeA))
	require.NoError(t, registry.Put(lakeB))
	authorizer := NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", lakeA)
	authorizer.GrantUsage("alice", lakeB)
	authorizer.GrantSelect("alice", mustCatalogIdentity(t, lakeB.UUID, []string{"analytics"}, "orders"))
	resolver := NewCatalogResolver(registry, authorizer)

	resolved, err := resolver.ResolveTable(context.Background(), "alice", CatalogSession{DefaultCatalog: "lake-a"}, CatalogTableReference{
		Catalog: "lake-b", Namespace: []string{"analytics"}, Table: "orders", ExplicitCatalog: true,
	})
	require.NoError(t, err)
	require.Equal(t, lakeB.UUID, resolved.Identity.CatalogUUID)
	require.Equal(t, "9:analytics", resolved.LogicalDatabase)
	require.Equal(t, resolved.Identity.VirtualObjectID(), resolved.VirtualObjectID)
}

func TestCatalogResolverUsesSessionDefaultForExternalReference(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	catalog := mustCatalogDescriptor(t, "lake", "catalog-1")
	require.NoError(t, registry.Put(catalog))
	authorizer := NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", catalog)
	authorizer.GrantSelect("alice", mustCatalogIdentity(t, catalog.UUID, []string{"analytics"}, "orders"))
	resolver := NewCatalogResolver(registry, authorizer)

	resolved, err := resolver.ResolveTable(context.Background(), "alice", CatalogSession{DefaultCatalog: "lake"}, CatalogTableReference{
		Namespace: []string{"analytics"}, Table: "orders",
	})
	require.NoError(t, err)
	require.Equal(t, catalog.UUID, resolved.Identity.CatalogUUID)
}

func TestCatalogResolverLeavesTwoPartNativeNameWhenNoCatalogIsSelected(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	resolver := NewCatalogResolver(registry, NewMemoryCatalogAuthorizer())

	_, err := resolver.ResolveTable(context.Background(), "alice", CatalogSession{}, CatalogTableReference{
		Namespace: []string{"analytics"}, Table: "orders",
	})
	require.ErrorIs(t, err, ErrNativeTableReference)
}

func TestCatalogResolverFailsClosedWithoutUsageOrSelect(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	catalog := mustCatalogDescriptor(t, "lake", "catalog-1")
	require.NoError(t, registry.Put(catalog))
	resolver := NewCatalogResolver(registry, NewMemoryCatalogAuthorizer())

	_, err := resolver.ResolveTable(context.Background(), "alice", CatalogSession{DefaultCatalog: "lake"}, CatalogTableReference{
		Namespace: []string{"analytics"}, Table: "orders",
	})
	require.ErrorIs(t, err, ErrCatalogPermissionDenied)
}

func TestMemoryCatalogRegistryRejectsDuplicateNamesAndInvalidDescriptors(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	catalog := mustCatalogDescriptor(t, "lake", "catalog-1")
	require.NoError(t, registry.Put(catalog))
	require.ErrorIs(t, registry.Put(catalog), ErrCatalogAlreadyExists)
	require.ErrorIs(t, registry.Put(ExternalCatalogDescriptor{Name: "", UUID: "catalog-2", Provider: "iceberg-rest"}), ErrInvalidCatalogDescriptor)
}

func TestCatalogRegistryCanBeInjectedIntoValueContext(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	ctx := &registryValueContext{values: make(map[fmt.Stringer]any)}
	SetCatalogRegistry(ctx, registry)
	loaded, err := CatalogRegistryFromContext(ctx)
	require.NoError(t, err)
	require.Same(t, registry, loaded)
}

func TestCatalogSessionCanBeInjectedAndCleared(t *testing.T) {
	ctx := &registryValueContext{values: make(map[fmt.Stringer]any)}
	SetCatalogSession(ctx, CatalogSession{DefaultCatalog: "lake"})
	require.Equal(t, "lake", CatalogSessionFromContext(ctx).DefaultCatalog)
	SetCatalogSession(ctx, CatalogSession{})
	require.Empty(t, CatalogSessionFromContext(ctx).DefaultCatalog)
}

func TestCatalogReferenceResolverHookFailsClosedWhenInvalid(t *testing.T) {
	ctx := &registryValueContext{values: make(map[fmt.Stringer]any)}
	resolver, err := CatalogReferenceResolverFromContext(ctx)
	require.NoError(t, err)
	require.Nil(t, resolver)
	ctx.values[CatalogReferenceResolverKey{}] = struct{}{}
	_, err = CatalogReferenceResolverFromContext(ctx)
	require.ErrorIs(t, err, ErrCatalogResolverNotReady)
}

func TestResolvedExternalTableBuildsPinnedObjectContext(t *testing.T) {
	registry := NewMemoryCatalogRegistry()
	catalog := mustCatalogDescriptor(t, "lake", "catalog-1")
	require.NoError(t, registry.Put(catalog))
	authorizer := NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", catalog)
	authorizer.GrantSelect("alice", mustCatalogIdentity(t, catalog.UUID, []string{"analytics"}, "orders"))
	resolver := NewCatalogResolver(registry, authorizer)
	resolved, err := resolver.ResolveTable(context.Background(), "alice", CatalogSession{DefaultCatalog: "lake"}, CatalogTableReference{
		Namespace: []string{"analytics"}, Table: "orders",
	})
	require.NoError(t, err)

	objectContext, err := NewExternalObjectContextFromResolvedTable(resolved, ExternalObjectContextInput{
		SchemaID: 7, SchemaFingerprint: "schema-v7", MetadataLocation: "metadata-101.json",
		SnapshotID: 101, ManifestList: "manifest-101",
	})
	require.NoError(t, err)
	require.Equal(t, resolved.Identity, objectContext.Identity)
	require.Equal(t, catalog.Name, objectContext.CatalogName)
	require.Equal(t, resolved.LogicalDatabase, objectContext.DatabaseName)
	require.Equal(t, resolved.VirtualObjectID, objectContext.VirtualObjectID)
	require.Equal(t, catalog.Provider, objectContext.Provider)
	require.Equal(t, catalog.CredentialProfile, objectContext.CredentialProfile)
}

func TestResolvedExternalTableRejectsDriftedPlanIdentity(t *testing.T) {
	resolved := ResolvedExternalTable{
		Catalog:         mustCatalogDescriptor(t, "lake", "catalog-1"),
		Identity:        mustCatalogIdentity(t, "catalog-1", []string{"analytics"}, "orders"),
		LogicalDatabase: "wrong-database",
	}
	resolved.VirtualObjectID = resolved.Identity.VirtualObjectID()
	_, err := NewExternalObjectContextFromResolvedTable(resolved, ExternalObjectContextInput{
		SchemaID: 1, SchemaFingerprint: "schema-v1", MetadataLocation: "metadata.json",
		SnapshotID: 1, ManifestList: "manifest.avro",
	})
	require.ErrorIs(t, err, ErrExternalObjectContextMismatch)
}

func mustCatalogDescriptor(t *testing.T, name, uuid string) ExternalCatalogDescriptor {
	t.Helper()
	descriptor, err := NewExternalCatalogDescriptor(name, uuid, "iceberg-rest", "cred-lake")
	require.NoError(t, err)
	return descriptor
}

type registryValueContext struct{ values map[fmt.Stringer]any }

func (c *registryValueContext) SetValue(key fmt.Stringer, value any) { c.values[key] = value }

func (c *registryValueContext) Value(key fmt.Stringer) any { return c.values[key] }
