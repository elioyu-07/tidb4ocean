// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// CatalogProviderFactory returns the remote provider configured for one local
// External Catalog descriptor. Endpoint and credential resolution belong in
// this server-side factory; neither value is copied into a plan context.
type CatalogProviderFactory func(context.Context, external.ExternalCatalogDescriptor) (CatalogProvider, error)

// CatalogStatementResolverAdapter bridges the generic CatalogResolver and the
// Iceberg REST Catalog provider at statement start. It performs local identity
// and privilege resolution first, then loads exactly one remote metadata record
// to construct the immutable pinned context consumed by the planner.
type CatalogStatementResolverAdapter struct {
	Resolver        *external.CatalogResolver
	ProviderFactory CatalogProviderFactory
	MetadataCache   *CatalogMetadataCache
	Principal       string
	Session         external.CatalogSession
}

var _ external.CatalogStatementResolver = (*CatalogStatementResolverAdapter)(nil)
var _ external.CatalogReferenceResolver = (*CatalogStatementResolverAdapter)(nil)

// NewCatalogStatementResolverAdapter constructs the optional planner hook.
// Callers inject the returned value under external.CatalogStatementResolverKey
// in the statement's PlanContext. A nil resolver or provider factory fails
// closed when ResolveExternalTable is called.
func NewCatalogStatementResolverAdapter(resolver *external.CatalogResolver, factory CatalogProviderFactory) *CatalogStatementResolverAdapter {
	return &CatalogStatementResolverAdapter{Resolver: resolver, ProviderFactory: factory}
}

// ResolveExternalTable resolves TableInfo's catalog-qualified identity and
// pins the current Iceberg metadata/snapshot. ExternalNamespace uses a dot as
// the SQL-facing separator for multi-level namespaces; each segment is kept
// separate before CatalogIdentity canonicalization.
func (a *CatalogStatementResolverAdapter) ResolveExternalTable(ctx context.Context, tableInfo *model.TableInfo) (external.ResolvedExternalTable, external.ExternalObjectContextInput, error) {
	if a == nil || a.Resolver == nil || a.ProviderFactory == nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, ErrStatementResolverNotReady
	}
	if tableInfo == nil || !tableInfo.IsExternal {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, external.ErrInvalidCatalogReference
	}
	namespace, err := parseNamespace(tableInfo.ExternalNamespace)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	if tableInfo.ExternalTableName == "" {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, fmt.Errorf("%w: table name is empty", external.ErrInvalidCatalogReference)
	}
	return a.ResolveCatalogTable(ctx, external.CatalogTableReference{
		Catalog:         tableInfo.ExternalCatalogProfile,
		Namespace:       namespace,
		Table:           tableInfo.ExternalTableName,
		ExplicitCatalog: tableInfo.ExternalCatalogProfile != "",
	})
}

// ResolveCatalogTable resolves an already parsed Catalog-qualified identity.
// This is the C3 seam used before a dynamic InfoSchema TableInfo exists; it
// applies the same Usage/External Select checks, provider lookup, and pinned
// metadata load as the legacy external-table adapter.
func (a *CatalogStatementResolverAdapter) ResolveCatalogTable(ctx context.Context, ref external.CatalogTableReference) (external.ResolvedExternalTable, external.ExternalObjectContextInput, error) {
	if a == nil || a.Resolver == nil || a.ProviderFactory == nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, ErrStatementResolverNotReady
	}
	resolved, err := a.Resolver.ResolveTable(ctx, a.Principal, a.Session, ref)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	provider, err := a.ProviderFactory(ctx, resolved.Catalog)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	if provider == nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, fmt.Errorf("%w: provider is nil", ErrCatalogUnavailable)
	}
	var metadata TableMetadata
	if a.MetadataCache != nil {
		metadata, err = a.MetadataCache.Load(ctx, provider, resolved.Identity)
	} else {
		metadata, err = provider.LoadTablePath(ctx, resolved.Identity.Namespace, resolved.Identity.Table)
	}
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	input, err := ContextInputFromMetadata(metadata)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	return resolved, input, nil
}

func parseNamespace(value string) ([]string, error) {
	if value == "" {
		return nil, fmt.Errorf("%w: namespace is empty", external.ErrInvalidCatalogReference)
	}
	if decoded, err := external.DecodeNamespaceKey(value); err == nil {
		return decoded, nil
	}
	segments := strings.Split(value, ".")
	for _, segment := range segments {
		if segment == "" {
			return nil, fmt.Errorf("%w: namespace contains an empty segment", external.ErrInvalidCatalogReference)
		}
	}
	return segments, nil
}
