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
	// PrincipalFunc and SessionFunc are used by production sessions so the
	// resolver observes authentication and SET CATALOG changes at statement
	// start. The scalar fields remain useful for deterministic tests.
	PrincipalFunc func() string
	SessionFunc   func() external.CatalogSession
}

var _ external.CatalogStatementResolver = (*CatalogStatementResolverAdapter)(nil)
var _ external.CatalogReferenceResolver = (*CatalogStatementResolverAdapter)(nil)
var _ external.CatalogReferenceMaterializer = (*CatalogStatementResolverAdapter)(nil)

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
	resolved, input, _, _, err := a.resolveCatalogTable(ctx, ref)
	return resolved, input, err
}

// ResolveAndMaterializeCatalogTable resolves and materializes one Catalog
// reference from the same metadata record used to pin the execution context.
// Providers that cannot derive schema from that pinned record fail closed.
func (a *CatalogStatementResolverAdapter) ResolveAndMaterializeCatalogTable(ctx context.Context, ref external.CatalogTableReference) (external.MaterializedExternalTable, error) {
	resolved, input, provider, metadata, err := a.resolveCatalogTable(ctx, ref)
	if err != nil {
		return external.MaterializedExternalTable{}, err
	}
	schemaProvider, ok := provider.(interface {
		SchemaFromMetadata(context.Context, TableMetadata) ([]*model.ColumnInfo, error)
	})
	if !ok {
		return external.MaterializedExternalTable{}, fmt.Errorf("%w: provider cannot materialize pinned schema", ErrCatalogUnavailable)
	}
	columns, err := schemaProvider.SchemaFromMetadata(ctx, metadata)
	if err != nil {
		return external.MaterializedExternalTable{}, err
	}
	return external.MaterializeExternalTable(resolved, input, columns)
}

func (a *CatalogStatementResolverAdapter) resolveCatalogTable(ctx context.Context, ref external.CatalogTableReference) (external.ResolvedExternalTable, external.ExternalObjectContextInput, CatalogProvider, TableMetadata, error) {
	if a == nil || a.Resolver == nil || a.ProviderFactory == nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, ErrStatementResolverNotReady
	}
	principal := a.Principal
	if a.PrincipalFunc != nil {
		principal = a.PrincipalFunc()
	}
	session := a.Session
	if a.SessionFunc != nil {
		session = a.SessionFunc()
	}
	resolved, err := a.Resolver.ResolveTable(ctx, principal, session, ref)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, err
	}
	provider, err := a.ProviderFactory(ctx, resolved.Catalog)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, err
	}
	if provider == nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, fmt.Errorf("%w: provider is nil", ErrCatalogUnavailable)
	}
	var metadata TableMetadata
	if a.MetadataCache != nil {
		metadata, err = a.MetadataCache.Load(ctx, provider, resolved.Identity)
	} else {
		metadata, err = provider.LoadTablePath(ctx, resolved.Identity.Namespace, resolved.Identity.Table)
	}
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, err
	}
	input, err := ContextInputFromMetadata(metadata)
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, err
	}
	// Planner stats are statement-start facts, just like the pinned snapshot
	// and schema. Populate them before materialization so the generic planner
	// can cost Catalog-native joins from manifest record/file metrics instead of
	// falling back to pseudo rows. Providers that cannot expose stats retain the
	// legacy unknown-cost behavior; they must not be guessed here.
	if statsProvider, ok := provider.(external.PlannerStatsProvider); ok {
		pinned, err := external.NewExternalObjectContextFromResolvedTable(resolved, input)
		if err != nil {
			return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, err
		}
		stats, err := statsProvider.PlannerStats(ctx, pinned)
		if err != nil {
			return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, nil, TableMetadata{}, err
		}
		// A provider may deliberately decline to expose planning metrics (for
		// example a metadata-only Catalog adapter without a manifest loader).
		// Preserve the legacy conservative path instead of attaching an empty,
		// invalid envelope that would make context construction fail. A pinned
		// envelope with unknown rows/bytes is still useful: its UnknownReasons
		// remain visible to EXPLAIN and the generic planner keeps the safe
		// fallback policy.
		if stats.SnapshotID != "" && stats.SchemaFingerprint != "" {
			input.PlannerStats = &stats
		}
	}
	return resolved, input, provider, metadata, nil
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
