// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"fmt"

	"github.com/pingcap/tidb/pkg/meta/model"
)

// CatalogStatementResolver is an injectable statement-start hook used by the
// planner. It returns resolver identity plus the one remote metadata record
// that will become the immutable ExternalObjectContext.
type CatalogStatementResolver interface {
	ResolveExternalTable(context.Context, *model.TableInfo) (ResolvedExternalTable, ExternalObjectContextInput, error)
}

// CatalogReferenceResolver is the SQL name-resolution seam for
// catalog.namespace.table identities. It is kept separate from the legacy
// TableInfo hook so the planner can resolve a three-part name before a local
// TableInfo exists.
type CatalogReferenceResolver interface {
	ResolveCatalogTable(context.Context, CatalogTableReference) (ResolvedExternalTable, ExternalObjectContextInput, error)
}

// CatalogReferenceMaterializer extends name resolution with dynamic schema
// materialization. The returned TableInfo is ephemeral; ObjectContext remains
// the immutable pinned execution payload.
type CatalogReferenceMaterializer interface {
	ResolveAndMaterializeCatalogTable(context.Context, CatalogTableReference) (MaterializedExternalTable, error)
}

type CatalogReferenceMaterializerKey struct{}

func (CatalogReferenceMaterializerKey) String() string {
	return "external.catalog_reference_materializer"
}

func CatalogReferenceMaterializerFromContext(ctx interface{ Value(fmt.Stringer) any }) (CatalogReferenceMaterializer, error) {
	value := ctx.Value(CatalogReferenceMaterializerKey{})
	if value == nil {
		return nil, nil
	}
	materializer, ok := value.(CatalogReferenceMaterializer)
	if !ok {
		return nil, fmt.Errorf("%w: invalid reference materializer", ErrCatalogResolverNotReady)
	}
	return materializer, nil
}

// CatalogReferenceResolverKey carries the name-resolution hook independently
// from the legacy external TableInfo hook. A missing value keeps native plans
// unchanged; an invalid value fails closed.
type CatalogReferenceResolverKey struct{}

func (CatalogReferenceResolverKey) String() string { return "external.catalog_reference_resolver" }

func CatalogReferenceResolverFromContext(ctx interface{ Value(fmt.Stringer) any }) (CatalogReferenceResolver, error) {
	value := ctx.Value(CatalogReferenceResolverKey{})
	if value == nil {
		return nil, nil
	}
	resolver, ok := value.(CatalogReferenceResolver)
	if !ok {
		return nil, fmt.Errorf("%w: invalid reference resolver", ErrCatalogResolverNotReady)
	}
	return resolver, nil
}

// CatalogStatementResolverKey is the ValueStoreContext key for the optional
// hook. No value means legacy planning and preserves existing SQL behavior.
type CatalogStatementResolverKey struct{}

func (CatalogStatementResolverKey) String() string { return "external.catalog_statement_resolver" }

func CatalogStatementResolverFromContext(ctx interface{ Value(fmt.Stringer) any }) (CatalogStatementResolver, error) {
	value := ctx.Value(CatalogStatementResolverKey{})
	if value == nil {
		return nil, nil
	}
	resolver, ok := value.(CatalogStatementResolver)
	if !ok {
		return nil, fmt.Errorf("%w: invalid statement resolver", ErrCatalogResolverNotReady)
	}
	return resolver, nil
}
