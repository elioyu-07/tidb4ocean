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
