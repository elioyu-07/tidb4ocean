// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// CatalogStore is the persistence seam for local External Catalog
// registration. A production implementation can use TiDB system tables; the
// resolver and control plane do not depend on SQL executor details.
type CatalogStore interface {
	Create(context.Context, ExternalCatalogDescriptor) error
	Get(context.Context, string) (ExternalCatalogDescriptor, error)
	Update(context.Context, ExternalCatalogDescriptor) error
	Delete(context.Context, string) (ExternalCatalogDescriptor, error)
	List(context.Context) ([]ExternalCatalogDescriptor, error)
}

// CatalogRow is the secret-free shape persisted by a system-table adapter.
// Endpoint/connection blobs and credential values are intentionally absent;
// providers resolve those through server-side profiles.
type CatalogRow struct {
	Name              string `json:"name"`
	UUID              string `json:"uuid"`
	Provider          string `json:"provider"`
	CredentialProfile string `json:"credential_profile,omitempty"`
	Owner             string `json:"owner,omitempty"`
	Version           int64  `json:"version"`
}

// CatalogRowBackend is the narrow persistence API implemented by a TiDB
// system-table layer. Keeping rows separate from SQL execution avoids a
// dependency from pkg/external back into planner/session packages.
type CatalogRowBackend interface {
	InsertCatalogRow(context.Context, CatalogRow) error
	GetCatalogRow(context.Context, string) (CatalogRow, error)
	UpdateCatalogRow(context.Context, CatalogRow) error
	DeleteCatalogRow(context.Context, string) (CatalogRow, error)
	ListCatalogRows(context.Context) ([]CatalogRow, error)
}

// SQLCatalogStore adapts a system-table row backend to CatalogStore. The
// backend owns transactions and SQL error translation; this adapter owns
// descriptor validation and ensures no secret-bearing fields cross the seam.
type SQLCatalogStore struct {
	Backend CatalogRowBackend
}

var _ CatalogStore = (*SQLCatalogStore)(nil)

func (s *SQLCatalogStore) Create(ctx context.Context, descriptor ExternalCatalogDescriptor) error {
	if err := descriptor.Validate(); err != nil {
		return err
	}
	if descriptor.Version == 0 {
		descriptor.Version = 1
	}
	backend, err := s.backend()
	if err != nil {
		return err
	}
	return backend.InsertCatalogRow(ctx, catalogDescriptorToRow(descriptor))
}

func (s *SQLCatalogStore) Get(ctx context.Context, name string) (ExternalCatalogDescriptor, error) {
	backend, err := s.backend()
	if err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	row, err := backend.GetCatalogRow(ctx, name)
	if err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	return catalogRowToDescriptor(row)
}

func (s *SQLCatalogStore) Update(ctx context.Context, descriptor ExternalCatalogDescriptor) error {
	if err := descriptor.Validate(); err != nil {
		return err
	}
	current, err := s.Get(ctx, descriptor.Name)
	if err != nil {
		return err
	}
	if descriptor.UUID != current.UUID || descriptor.Version != current.Version {
		return fmt.Errorf("%w: expected version %d", ErrCatalogVersionConflict, current.Version)
	}
	descriptor.Version++
	backend, err := s.backend()
	if err != nil {
		return err
	}
	return backend.UpdateCatalogRow(ctx, catalogDescriptorToRow(descriptor))
}

func (s *SQLCatalogStore) Delete(ctx context.Context, name string) (ExternalCatalogDescriptor, error) {
	backend, err := s.backend()
	if err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	row, err := backend.DeleteCatalogRow(ctx, name)
	if err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	return catalogRowToDescriptor(row)
}

func (s *SQLCatalogStore) List(ctx context.Context) ([]ExternalCatalogDescriptor, error) {
	backend, err := s.backend()
	if err != nil {
		return nil, err
	}
	rows, err := backend.ListCatalogRows(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]ExternalCatalogDescriptor, 0, len(rows))
	for _, row := range rows {
		descriptor, err := catalogRowToDescriptor(row)
		if err != nil {
			return nil, err
		}
		result = append(result, descriptor)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (s *SQLCatalogStore) backend() (CatalogRowBackend, error) {
	if s == nil || s.Backend == nil {
		return nil, fmt.Errorf("%w: row backend is nil", ErrCatalogResolverNotReady)
	}
	return s.Backend, nil
}

func catalogDescriptorToRow(descriptor ExternalCatalogDescriptor) CatalogRow {
	return CatalogRow{
		Name: descriptor.Name, UUID: descriptor.UUID, Provider: descriptor.Provider,
		CredentialProfile: descriptor.CredentialProfile, Owner: descriptor.Owner, Version: descriptor.Version,
	}
}

func catalogRowToDescriptor(row CatalogRow) (ExternalCatalogDescriptor, error) {
	descriptor := ExternalCatalogDescriptor{
		Name: row.Name, UUID: row.UUID, Provider: row.Provider,
		CredentialProfile: row.CredentialProfile, Owner: row.Owner, Version: row.Version,
	}
	if descriptor.Version == 0 {
		descriptor.Version = 1
	}
	if err := descriptor.Validate(); err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	return descriptor, nil
}

// CatalogCacheInvalidator is implemented by metadata caches that must be
// invalidated when local registration is dropped. It never performs a remote
// Iceberg delete.
type CatalogCacheInvalidator interface {
	InvalidateCatalog(string)
}

// MemoryCatalogStore is a restart/load deterministic store substitute used by
// control-plane tests. Values are copied at API boundaries as a persistence
// adapter would do when encoding/decoding rows.
type MemoryCatalogStore struct {
	mu       sync.RWMutex
	catalogs map[string]ExternalCatalogDescriptor
}

func NewMemoryCatalogStore() *MemoryCatalogStore {
	return &MemoryCatalogStore{catalogs: make(map[string]ExternalCatalogDescriptor)}
}

func (s *MemoryCatalogStore) Create(ctx context.Context, descriptor ExternalCatalogDescriptor) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if err := descriptor.Validate(); err != nil {
		return err
	}
	if descriptor.Version == 0 {
		descriptor.Version = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.catalogs[descriptor.Name]; exists {
		return fmt.Errorf("%w: %s", ErrCatalogAlreadyExists, descriptor.Name)
	}
	s.catalogs[descriptor.Name] = cloneCatalogDescriptor(descriptor)
	return nil
}

func (s *MemoryCatalogStore) Get(ctx context.Context, name string) (ExternalCatalogDescriptor, error) {
	if err := contextError(ctx); err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	s.mu.RLock()
	descriptor, ok := s.catalogs[name]
	s.mu.RUnlock()
	if !ok {
		return ExternalCatalogDescriptor{}, fmt.Errorf("%w: %s", ErrCatalogNotFound, name)
	}
	return cloneCatalogDescriptor(descriptor), nil
}

func (s *MemoryCatalogStore) Update(ctx context.Context, descriptor ExternalCatalogDescriptor) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if err := descriptor.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.catalogs[descriptor.Name]
	if !ok {
		return fmt.Errorf("%w: %s", ErrCatalogNotFound, descriptor.Name)
	}
	if descriptor.UUID != current.UUID {
		return fmt.Errorf("%w: UUID cannot change", ErrCatalogVersionConflict)
	}
	if descriptor.Version != current.Version {
		return fmt.Errorf("%w: expected %d, got %d", ErrCatalogVersionConflict, current.Version, descriptor.Version)
	}
	descriptor.Version++
	s.catalogs[descriptor.Name] = cloneCatalogDescriptor(descriptor)
	return nil
}

func (s *MemoryCatalogStore) Delete(ctx context.Context, name string) (ExternalCatalogDescriptor, error) {
	if err := contextError(ctx); err != nil {
		return ExternalCatalogDescriptor{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	descriptor, ok := s.catalogs[name]
	if !ok {
		return ExternalCatalogDescriptor{}, fmt.Errorf("%w: %s", ErrCatalogNotFound, name)
	}
	delete(s.catalogs, name)
	return cloneCatalogDescriptor(descriptor), nil
}

func (s *MemoryCatalogStore) List(ctx context.Context) ([]ExternalCatalogDescriptor, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	result := make([]ExternalCatalogDescriptor, 0, len(s.catalogs))
	for _, descriptor := range s.catalogs {
		result = append(result, cloneCatalogDescriptor(descriptor))
	}
	s.mu.RUnlock()
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

// PersistentCatalogRegistry adapts a CatalogStore to query-time lookup and
// control-plane lifecycle operations. The cache invalidator is local-only;
// Drop never invokes a provider or mutates remote data.
type PersistentCatalogRegistry struct {
	Store            CatalogStore
	CacheInvalidator CatalogCacheInvalidator
}

var _ CatalogRegistry = (*PersistentCatalogRegistry)(nil)

func NewPersistentCatalogRegistry(store CatalogStore) *PersistentCatalogRegistry {
	return &PersistentCatalogRegistry{Store: store}
}

func (r *PersistentCatalogRegistry) Get(ctx context.Context, name string) (ExternalCatalogDescriptor, error) {
	if r == nil || r.Store == nil {
		return ExternalCatalogDescriptor{}, fmt.Errorf("%w: store is nil", ErrCatalogResolverNotReady)
	}
	return r.Store.Get(ctx, name)
}

func (r *PersistentCatalogRegistry) Create(ctx context.Context, descriptor ExternalCatalogDescriptor) error {
	if r == nil || r.Store == nil {
		return fmt.Errorf("%w: store is nil", ErrCatalogResolverNotReady)
	}
	return r.Store.Create(ctx, descriptor)
}

func (r *PersistentCatalogRegistry) Update(ctx context.Context, descriptor ExternalCatalogDescriptor) error {
	if r == nil || r.Store == nil {
		return fmt.Errorf("%w: store is nil", ErrCatalogResolverNotReady)
	}
	return r.Store.Update(ctx, descriptor)
}

func (r *PersistentCatalogRegistry) Drop(ctx context.Context, name string) error {
	if r == nil || r.Store == nil {
		return fmt.Errorf("%w: store is nil", ErrCatalogResolverNotReady)
	}
	descriptor, err := r.Store.Delete(ctx, name)
	if err != nil {
		return err
	}
	if r.CacheInvalidator != nil {
		r.CacheInvalidator.InvalidateCatalog(descriptor.UUID)
	}
	return nil
}

func (r *PersistentCatalogRegistry) List(ctx context.Context) ([]ExternalCatalogDescriptor, error) {
	if r == nil || r.Store == nil {
		return nil, fmt.Errorf("%w: store is nil", ErrCatalogResolverNotReady)
	}
	return r.Store.List(ctx)
}

func cloneCatalogDescriptor(descriptor ExternalCatalogDescriptor) ExternalCatalogDescriptor {
	return descriptor
}
