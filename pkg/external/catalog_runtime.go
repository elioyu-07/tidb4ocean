// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"fmt"
	"sync"
)

// CatalogRuntimeContext contains the per-session dependencies needed to build
// Catalog-native resolver hooks. The callbacks are intentionally late-bound so
// SET CATALOG and authentication changes are observed for every statement.
type CatalogRuntimeContext struct {
	Registry   CatalogRegistry
	Authorizer CatalogAuthorizer
	Principal  func() string
	Session    func() CatalogSession
}

// CatalogRuntime is the set of optional planner hooks installed on a TiDB
// session. Keeping the bundle in this package avoids a dependency from the
// session package to a concrete remote Catalog implementation.
type CatalogRuntime struct {
	StatementResolver     CatalogStatementResolver
	ReferenceResolver     CatalogReferenceResolver
	ReferenceMaterializer CatalogReferenceMaterializer
	// CacheInvalidator is installed in the session context so control-plane
	// REFRESH can invalidate the same metadata cache used by the resolver.
	// Keeping this as the source-neutral interface avoids an external->Iceberg
	// dependency in the executor.
	CacheInvalidator CatalogCacheInvalidator
}

type CatalogCacheInvalidatorKey struct{}

func (CatalogCacheInvalidatorKey) String() string {
	return "external.catalog_cache_invalidator"
}

func SetCatalogCacheInvalidator(ctx interface{ SetValue(fmt.Stringer, any) }, invalidator CatalogCacheInvalidator) {
	if ctx != nil {
		ctx.SetValue(CatalogCacheInvalidatorKey{}, invalidator)
	}
}

func CatalogCacheInvalidatorFromContext(ctx interface{ Value(fmt.Stringer) any }) CatalogCacheInvalidator {
	if ctx == nil {
		return nil
	}
	invalidator, _ := ctx.Value(CatalogCacheInvalidatorKey{}).(CatalogCacheInvalidator)
	return invalidator
}

// CatalogRuntimeFactory builds one runtime bundle per SQL session. The
// embedding server (for example cmd/tidb-server) supplies the concrete REST
// provider factory; ordinary TiDB builds leave it unset and preserve native
// behavior while still failing closed for Catalog-qualified names.
type CatalogRuntimeFactory func(CatalogRuntimeContext) CatalogRuntime

// CatalogAuthorizationBinding carries the worker re-authorization callback
// from a session into an executor context without exposing session internals
// to the external reader package.
type CatalogAuthorizationBinding struct {
	Principal  func() string
	Authorizer func() CatalogAuthorizer
}

type CatalogAuthorizationBindingKey struct{}

func (CatalogAuthorizationBindingKey) String() string {
	return "external.catalog_authorization_binding"
}

func SetCatalogAuthorizationBinding(ctx interface{ SetValue(fmt.Stringer, any) }, binding CatalogAuthorizationBinding) {
	if ctx != nil {
		ctx.SetValue(CatalogAuthorizationBindingKey{}, binding)
	}
}

func CatalogAuthorizationBindingFromContext(ctx interface{ Value(fmt.Stringer) any }) (CatalogAuthorizationBinding, bool) {
	if ctx == nil {
		return CatalogAuthorizationBinding{}, false
	}
	binding, ok := ctx.Value(CatalogAuthorizationBindingKey{}).(CatalogAuthorizationBinding)
	return binding, ok && binding.Authorizer != nil
}

var catalogRuntimeFactory struct {
	sync.RWMutex
	factory CatalogRuntimeFactory
}

// SetCatalogRuntimeFactory installs the process-level runtime factory. It is
// safe to call during server startup before sessions are created.
func SetCatalogRuntimeFactory(factory CatalogRuntimeFactory) {
	catalogRuntimeFactory.Lock()
	catalogRuntimeFactory.factory = factory
	catalogRuntimeFactory.Unlock()
}

func catalogRuntimeFactoryFromGlobal() CatalogRuntimeFactory {
	catalogRuntimeFactory.RLock()
	factory := catalogRuntimeFactory.factory
	catalogRuntimeFactory.RUnlock()
	return factory
}

// InstallCatalogRuntime creates and installs the resolver hooks for one
// session. A nil factory is a deliberate no-op for native-only deployments.
func InstallCatalogRuntime(ctx interface{ SetValue(fmt.Stringer, any) }, runtimeContext CatalogRuntimeContext) {
	factory := catalogRuntimeFactoryFromGlobal()
	if factory == nil || ctx == nil {
		return
	}
	runtime := factory(runtimeContext)
	if runtime.StatementResolver != nil {
		ctx.SetValue(CatalogStatementResolverKey{}, runtime.StatementResolver)
	}
	if runtime.ReferenceResolver != nil {
		ctx.SetValue(CatalogReferenceResolverKey{}, runtime.ReferenceResolver)
	}
	if runtime.ReferenceMaterializer != nil {
		ctx.SetValue(CatalogReferenceMaterializerKey{}, runtime.ReferenceMaterializer)
	}
	if runtime.CacheInvalidator != nil {
		SetCatalogCacheInvalidator(ctx, runtime.CacheInvalidator)
	}
}
