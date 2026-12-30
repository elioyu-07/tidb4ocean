// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

type catalogRuntimeContext struct {
	values map[fmt.Stringer]any
}

func (c *catalogRuntimeContext) SetValue(key fmt.Stringer, value any) {
	if c.values == nil {
		c.values = make(map[fmt.Stringer]any)
	}
	c.values[key] = value
}

func (c *catalogRuntimeContext) Value(key fmt.Stringer) any {
	if c == nil || c.values == nil {
		return nil
	}
	return c.values[key]
}

func TestInstallCatalogRuntimeInstallsAllPlannerHooks(t *testing.T) {
	previous := catalogRuntimeFactoryFromGlobal()
	t.Cleanup(func() { SetCatalogRuntimeFactory(previous) })
	statement := struct{ CatalogStatementResolver }{}
	reference := struct{ CatalogReferenceResolver }{}
	materializer := struct{ CatalogReferenceMaterializer }{}
	SetCatalogRuntimeFactory(func(CatalogRuntimeContext) CatalogRuntime {
		return CatalogRuntime{
			StatementResolver:     statement,
			ReferenceResolver:     reference,
			ReferenceMaterializer: materializer,
		}
	})

	ctx := &catalogRuntimeContext{}
	InstallCatalogRuntime(ctx, CatalogRuntimeContext{})
	require.Equal(t, statement, ctx.values[CatalogStatementResolverKey{}])
	require.Equal(t, reference, ctx.values[CatalogReferenceResolverKey{}])
	require.Equal(t, materializer, ctx.values[CatalogReferenceMaterializerKey{}])
}

type testCatalogCacheInvalidator struct{ uuid string }

func (i *testCatalogCacheInvalidator) InvalidateCatalog(uuid string) { i.uuid = uuid }

func TestInstallCatalogRuntimeInstallsCacheInvalidator(t *testing.T) {
	previous := catalogRuntimeFactoryFromGlobal()
	t.Cleanup(func() { SetCatalogRuntimeFactory(previous) })
	invalidator := &testCatalogCacheInvalidator{}
	SetCatalogRuntimeFactory(func(CatalogRuntimeContext) CatalogRuntime {
		return CatalogRuntime{CacheInvalidator: invalidator}
	})

	ctx := &catalogRuntimeContext{}
	InstallCatalogRuntime(ctx, CatalogRuntimeContext{})
	recovered := CatalogCacheInvalidatorFromContext(ctx)
	require.Same(t, invalidator, recovered)
}
