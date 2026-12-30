// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	ErrInvalidCatalogDescriptor = errors.New("invalid external catalog descriptor")
	ErrCatalogAlreadyExists     = errors.New("external catalog already exists")
	ErrCatalogNotFound          = errors.New("external catalog not found")
	ErrCatalogVersionConflict   = errors.New("external catalog version conflict")
	ErrCatalogPermissionDenied  = errors.New("external catalog permission denied")
	ErrNativeTableReference     = errors.New("table reference belongs to native catalog")
	ErrInvalidCatalogReference  = errors.New("invalid external catalog table reference")
	ErrExternalTableReadOnly    = errors.New("external table is read-only")
	ErrLegacyExternalTable      = errors.New("legacy CREATE EXTERNAL TABLE is not supported for Iceberg; use CREATE EXTERNAL CATALOG")
	ErrCatalogResolverNotReady  = errors.New("catalog resolver is not configured")
)

// ExternalCatalogDescriptor is the local identity needed to resolve a remote
// Catalog. Connection properties and credential values stay behind the
// CatalogRegistry/provider adapters; only the credential reference is exposed
// to the resolver and plan context.
type ExternalCatalogDescriptor struct {
	Name              string `json:"name"`
	UUID              string `json:"uuid"`
	Provider          string `json:"provider"`
	CredentialProfile string `json:"credential_profile,omitempty"`
	Owner             string `json:"owner,omitempty"`
	Version           int64  `json:"version"`
}

func NewExternalCatalogDescriptor(name, uuid, provider, credentialProfile string) (ExternalCatalogDescriptor, error) {
	descriptor := ExternalCatalogDescriptor{
		Name:              name,
		UUID:              uuid,
		Provider:          provider,
		CredentialProfile: credentialProfile,
		Version:           1,
	}
	if err := descriptor.Validate(); err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	return descriptor, nil
}

func (d ExternalCatalogDescriptor) Validate() error {
	if d.Name == "" || d.UUID == "" || d.Provider == "" {
		return fmt.Errorf("%w: name, UUID, and provider are required", ErrInvalidCatalogDescriptor)
	}
	return nil
}

// CatalogRegistry is the narrow seam used by CatalogResolver. Mutating
// operations belong to the control plane; query planning needs only lookup.
type CatalogRegistry interface {
	Get(context.Context, string) (ExternalCatalogDescriptor, error)
}

// CatalogRegistryKey carries the process-local registry into session/plan
// contexts without coupling parser/planner packages to a storage adapter.
type CatalogRegistryKey struct{}

func (CatalogRegistryKey) String() string { return "external.catalog_registry" }

// SetCatalogRegistry installs a registry on a ValueStoreContext (for example a
// TiDB session). The registry itself contains no remote secrets.
func SetCatalogRegistry(ctx interface{ SetValue(fmt.Stringer, any) }, registry CatalogRegistry) {
	if ctx != nil {
		ctx.SetValue(CatalogRegistryKey{}, registry)
	}
}

func CatalogRegistryFromContext(ctx interface{ Value(fmt.Stringer) any }) (CatalogRegistry, error) {
	if ctx == nil {
		return nil, nil
	}
	value := ctx.Value(CatalogRegistryKey{})
	if value == nil {
		return nil, nil
	}
	registry, ok := value.(CatalogRegistry)
	if !ok {
		return nil, fmt.Errorf("%w: invalid registry", ErrCatalogResolverNotReady)
	}
	return registry, nil
}

// MemoryCatalogRegistry is a deterministic registry adapter for the first
// vertical slice and resolver tests. A system-table adapter will implement the
// same CatalogRegistry seam.
type MemoryCatalogRegistry struct {
	mu       sync.RWMutex
	catalogs map[string]ExternalCatalogDescriptor
}

func NewMemoryCatalogRegistry() *MemoryCatalogRegistry {
	return &MemoryCatalogRegistry{catalogs: make(map[string]ExternalCatalogDescriptor)}
}

func (r *MemoryCatalogRegistry) Put(descriptor ExternalCatalogDescriptor) error {
	if r == nil {
		return fmt.Errorf("%w: registry is nil", ErrCatalogResolverNotReady)
	}
	if err := descriptor.Validate(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.catalogs[descriptor.Name]; exists {
		return fmt.Errorf("%w: %s", ErrCatalogAlreadyExists, descriptor.Name)
	}
	r.catalogs[descriptor.Name] = descriptor
	return nil
}

func (r *MemoryCatalogRegistry) Get(ctx context.Context, name string) (ExternalCatalogDescriptor, error) {
	if err := contextError(ctx); err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	if r == nil {
		return ExternalCatalogDescriptor{}, fmt.Errorf("%w: registry is nil", ErrCatalogResolverNotReady)
	}
	r.mu.RLock()
	descriptor, ok := r.catalogs[name]
	r.mu.RUnlock()
	if !ok {
		return ExternalCatalogDescriptor{}, fmt.Errorf("%w: %s", ErrCatalogNotFound, name)
	}
	return descriptor, nil
}

// CatalogAuthorizer owns local Catalog Usage and External Select checks. A
// resolver never treats remote Catalog ACLs as local TiDB grants.
type CatalogAuthorizer interface {
	CheckUsage(context.Context, string, ExternalCatalogDescriptor) error
	CheckSelect(context.Context, string, CatalogIdentity) error
}

// MemoryCatalogAuthorizer is a fail-closed test adapter for local grants.
type MemoryCatalogAuthorizer struct {
	mu      sync.RWMutex
	usage   map[string]struct{}
	selects map[string]struct{}
}

func NewMemoryCatalogAuthorizer() *MemoryCatalogAuthorizer {
	return &MemoryCatalogAuthorizer{
		usage:   make(map[string]struct{}),
		selects: make(map[string]struct{}),
	}
}

func (a *MemoryCatalogAuthorizer) GrantUsage(principal string, catalog ExternalCatalogDescriptor) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.usage[principal+"\x00"+catalog.UUID] = struct{}{}
	a.mu.Unlock()
}

func (a *MemoryCatalogAuthorizer) GrantSelect(principal string, identity CatalogIdentity) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.selects[principal+"\x00"+identity.Canonical()] = struct{}{}
	a.mu.Unlock()
}

func (a *MemoryCatalogAuthorizer) CheckUsage(ctx context.Context, principal string, catalog ExternalCatalogDescriptor) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if a == nil {
		return fmt.Errorf("%w: authorizer is nil", ErrCatalogPermissionDenied)
	}
	a.mu.RLock()
	_, ok := a.usage[principal+"\x00"+catalog.UUID]
	a.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: usage on %s", ErrCatalogPermissionDenied, catalog.Name)
	}
	return nil
}

func (a *MemoryCatalogAuthorizer) CheckSelect(ctx context.Context, principal string, identity CatalogIdentity) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if a == nil {
		return fmt.Errorf("%w: authorizer is nil", ErrCatalogPermissionDenied)
	}
	a.mu.RLock()
	_, ok := a.selects[principal+"\x00"+identity.Canonical()]
	a.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: select on %s", ErrCatalogPermissionDenied, identity.Table)
	}
	return nil
}

// CatalogSession carries only the session default. It does not alter native
// two-part resolution when DefaultCatalog is empty.
type CatalogSession struct {
	DefaultCatalog string
}

// CatalogSessionKey carries the session's default Catalog through a TiDB
// ValueStoreContext without coupling parser/executor packages to resolver
// implementation details.
type CatalogSessionKey struct{}

func (CatalogSessionKey) String() string { return "external.catalog_session" }

// SetCatalogSession stores the session default used by Catalog-native name
// resolution. An empty DefaultCatalog intentionally restores native two-part
// name semantics.
func SetCatalogSession(ctx interface{ SetValue(fmt.Stringer, any) }, session CatalogSession) {
	if ctx != nil {
		ctx.SetValue(CatalogSessionKey{}, session)
	}
}

// CatalogSessionFromContext returns the current session default, or the empty
// native-mode session when no Catalog has been selected.
func CatalogSessionFromContext(ctx interface{ Value(fmt.Stringer) any }) CatalogSession {
	if ctx == nil {
		return CatalogSession{}
	}
	if session, ok := ctx.Value(CatalogSessionKey{}).(CatalogSession); ok {
		return session
	}
	return CatalogSession{}
}

// CatalogTableReference is the parser-neutral name shape consumed by the
// resolver. ExplicitCatalog distinguishes catalog-qualified syntax from a
// native two-part name that may use the session default.
type CatalogTableReference struct {
	Catalog         string
	Namespace       []string
	Table           string
	ExplicitCatalog bool
}

// ResolvedExternalTable is immutable resolver output used to build a plan and
// External Object Context.
type ResolvedExternalTable struct {
	Catalog         ExternalCatalogDescriptor
	Identity        CatalogIdentity
	LogicalDatabase string
	VirtualObjectID string
}

// NewExternalObjectContextFromResolvedTable converts resolver output plus
// statement-start remote metadata into the immutable worker payload. Provider
// and credential references default from the persisted catalog descriptor and
// cannot be silently overridden by a plan caller.
func NewExternalObjectContextFromResolvedTable(resolved ResolvedExternalTable, input ExternalObjectContextInput) (ExternalObjectContext, error) {
	if err := resolved.Catalog.Validate(); err != nil {
		return ExternalObjectContext{}, err
	}
	if err := resolved.Identity.Validate(); err != nil {
		return ExternalObjectContext{}, err
	}
	if resolved.Identity.CatalogUUID != resolved.Catalog.UUID {
		return ExternalObjectContext{}, ErrExternalObjectContextMismatch
	}
	if input.CatalogName == "" {
		input.CatalogName = resolved.Catalog.Name
	} else if input.CatalogName != resolved.Catalog.Name {
		return ExternalObjectContext{}, ErrExternalObjectContextMismatch
	}
	if resolved.LogicalDatabase != resolved.Identity.NamespaceKey() || resolved.VirtualObjectID != resolved.Identity.VirtualObjectID() {
		return ExternalObjectContext{}, ErrExternalObjectContextMismatch
	}
	if input.DatabaseName == "" {
		input.DatabaseName = resolved.LogicalDatabase
	} else if input.DatabaseName != resolved.LogicalDatabase {
		return ExternalObjectContext{}, ErrExternalObjectContextMismatch
	}
	if input.Provider == "" {
		input.Provider = resolved.Catalog.Provider
	} else if input.Provider != resolved.Catalog.Provider {
		return ExternalObjectContext{}, ErrExternalObjectContextMismatch
	}
	if input.CredentialProfile == "" {
		input.CredentialProfile = resolved.Catalog.CredentialProfile
	} else if resolved.Catalog.CredentialProfile != "" && input.CredentialProfile != resolved.Catalog.CredentialProfile {
		return ExternalObjectContext{}, ErrExternalObjectContextMismatch
	}
	return NewExternalObjectContext(resolved.Identity, input)
}

// CatalogResolver applies SQL catalog precedence and local authorization. It
// deliberately does not perform remote REST I/O in this tracer bullet; a
// CatalogProvider is the next seam that will load namespace/table metadata.
type CatalogResolver struct {
	registry   CatalogRegistry
	authorizer CatalogAuthorizer
}

func NewCatalogResolver(registry CatalogRegistry, authorizer CatalogAuthorizer) *CatalogResolver {
	return &CatalogResolver{registry: registry, authorizer: authorizer}
}

func (r *CatalogResolver) ResolveTable(ctx context.Context, principal string, session CatalogSession, ref CatalogTableReference) (ResolvedExternalTable, error) {
	if r == nil || r.registry == nil {
		return ResolvedExternalTable{}, fmt.Errorf("%w: registry is nil", ErrCatalogResolverNotReady)
	}
	if !ref.ExplicitCatalog && ref.Catalog == "" && session.DefaultCatalog == "" {
		return ResolvedExternalTable{}, ErrNativeTableReference
	}
	catalogName := ref.Catalog
	if catalogName == "" {
		catalogName = session.DefaultCatalog
	}
	if ref.ExplicitCatalog && catalogName == "" {
		return ResolvedExternalTable{}, fmt.Errorf("%w: explicit catalog is empty", ErrInvalidCatalogReference)
	}
	descriptor, err := r.registry.Get(ctx, catalogName)
	if err != nil {
		return ResolvedExternalTable{}, err
	}
	if r.authorizer == nil {
		return ResolvedExternalTable{}, fmt.Errorf("%w: authorizer is nil", ErrCatalogPermissionDenied)
	}
	if err := r.authorizer.CheckUsage(ctx, principal, descriptor); err != nil {
		return ResolvedExternalTable{}, err
	}
	identity, err := NewCatalogIdentity(descriptor.UUID, ref.Namespace, ref.Table)
	if err != nil {
		return ResolvedExternalTable{}, fmt.Errorf("%w: %v", ErrInvalidCatalogReference, err)
	}
	if err := r.authorizer.CheckSelect(ctx, principal, identity); err != nil {
		return ResolvedExternalTable{}, err
	}
	return ResolvedExternalTable{
		Catalog:         descriptor,
		Identity:        identity,
		LogicalDatabase: identity.NamespaceKey(),
		VirtualObjectID: identity.VirtualObjectID(),
	}, nil
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
