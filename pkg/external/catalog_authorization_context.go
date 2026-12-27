// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"fmt"
)

type catalogAuthorizationContextKey struct{}

type catalogAuthorizationContext struct {
	principal  string
	authorizer CatalogAuthorizer
}

// WithCatalogAuthorization attaches the local Catalog Usage/External Select
// checker used when a worker restores a pinned object context. Credentials are
// not part of this value and remain inside the provider/credential adapter.
func WithCatalogAuthorization(ctx context.Context, principal string, authorizer CatalogAuthorizer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, catalogAuthorizationContextKey{}, catalogAuthorizationContext{
		principal: principal, authorizer: authorizer,
	})
}

func authorizeExternalObjectContext(ctx context.Context, objectContext ExternalObjectContext) error {
	if ctx == nil {
		return nil
	}
	value := ctx.Value(catalogAuthorizationContextKey{})
	if value == nil {
		if objectContext.CatalogName != "" {
			return fmt.Errorf("%w: worker authorization is missing", ErrCatalogPermissionDenied)
		}
		return nil
	}
	authorization, ok := value.(catalogAuthorizationContext)
	if !ok || authorization.authorizer == nil {
		return fmt.Errorf("%w: invalid worker authorizer", ErrCatalogPermissionDenied)
	}
	descriptor, err := NewExternalCatalogDescriptor(
		objectContext.CatalogName,
		objectContext.Identity.CatalogUUID,
		objectContext.Provider,
		objectContext.CredentialProfile,
	)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrCatalogPermissionDenied, err)
	}
	if err := authorization.authorizer.CheckUsage(ctx, authorization.principal, descriptor); err != nil {
		return err
	}
	return authorization.authorizer.CheckSelect(ctx, authorization.principal, objectContext.Identity)
}

// RestoreExternalObjectContext validates and authorizes a serialized worker
// payload before it can be handed to a pinned provider. It deliberately does
// not refresh remote metadata or resolve a newer snapshot.
func RestoreExternalObjectContext(ctx context.Context, data []byte) (ExternalObjectContext, error) {
	if ctx != nil {
		if value := ctx.Value(externalSessionScopeContextKey{}); value != nil {
			scope, ok := value.(*ExternalSessionScope)
			if !ok || scope == nil || scope.Err() != nil {
				return ExternalObjectContext{}, ErrRuntimeScopeClosed
			}
		}
	}
	objectContext, err := UnmarshalExternalObjectContext(data)
	if err != nil {
		return ExternalObjectContext{}, err
	}
	if err := authorizeExternalObjectContext(ctx, objectContext); err != nil {
		return ExternalObjectContext{}, err
	}
	return objectContext, nil
}
