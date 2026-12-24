// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/external"
)

const defaultCatalogMetadataTTL = 5 * time.Minute

// CatalogMetadataCache stores immutable copies of remote table metadata. It
// is statement-planning state only: expired entries trigger a synchronous
// reload and a failed reload is returned to the caller instead of silently
// executing from stale metadata.
type CatalogMetadataCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	entries map[string]catalogMetadataCacheEntry
}

type catalogMetadataCacheEntry struct {
	metadata  TableMetadata
	fetchedAt time.Time
}

// NewCatalogMetadataCache creates a cache with the product default five-minute
// freshness window. Tests may use NewCatalogMetadataCacheWithTTL to control
// expiry deterministically.
func NewCatalogMetadataCache() *CatalogMetadataCache {
	return NewCatalogMetadataCacheWithTTL(defaultCatalogMetadataTTL)
}

func NewCatalogMetadataCacheWithTTL(ttl time.Duration) *CatalogMetadataCache {
	if ttl <= 0 {
		ttl = defaultCatalogMetadataTTL
	}
	return &CatalogMetadataCache{ttl: ttl, now: time.Now, entries: make(map[string]catalogMetadataCacheEntry)}
}

// Load returns fresh metadata or synchronously refreshes an expired entry.
// Cache hits return a defensive copy. A provider error never falls back to a
// stale entry for query planning.
func (c *CatalogMetadataCache) Load(ctx context.Context, provider CatalogProvider, identity external.CatalogIdentity) (TableMetadata, error) {
	if c == nil || provider == nil {
		return TableMetadata{}, fmt.Errorf("%w: metadata cache/provider is nil", ErrCatalogUnavailable)
	}
	if err := identity.Validate(); err != nil {
		return TableMetadata{}, err
	}
	key := identity.Canonical()
	now := c.nowTime()
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[string]catalogMetadataCacheEntry)
	}
	ttl := c.ttl
	if ttl <= 0 {
		ttl = defaultCatalogMetadataTTL
	}
	entry, ok := c.entries[key]
	if ok && now.Sub(entry.fetchedAt) < ttl {
		metadata := cloneTableMetadata(entry.metadata)
		c.mu.Unlock()
		return metadata, nil
	}
	c.mu.Unlock()

	metadata, err := provider.LoadTablePath(ctx, identity.Namespace, identity.Table)
	if err != nil {
		return TableMetadata{}, err
	}
	if _, err := ContextInputFromMetadata(metadata); err != nil {
		return TableMetadata{}, err
	}
	c.mu.Lock()
	c.entries[key] = catalogMetadataCacheEntry{metadata: cloneTableMetadata(metadata), fetchedAt: c.nowTime()}
	c.mu.Unlock()
	return cloneTableMetadata(metadata), nil
}

// Refresh invalidates one identity and immediately loads a new authoritative
// record. A failed refresh returns an error and leaves no usable fresh entry.
func (c *CatalogMetadataCache) Refresh(ctx context.Context, provider CatalogProvider, identity external.CatalogIdentity) (TableMetadata, error) {
	c.Invalidate(identity)
	return c.Load(ctx, provider, identity)
}

// Invalidate removes one table entry. It is safe to call for an unknown key.
func (c *CatalogMetadataCache) Invalidate(identity external.CatalogIdentity) {
	if c == nil {
		return
	}
	c.mu.Lock()
	delete(c.entries, identity.Canonical())
	c.mu.Unlock()
}

// InvalidateCatalog removes all table entries for one external Catalog UUID.
func (c *CatalogMetadataCache) InvalidateCatalog(catalogUUID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	for key := range c.entries {
		// Identity is not stored separately; canonical keys include the UUID,
		// so only remove entries whose key prefix contains this UUID. The exact
		// identity key is length-prefixed and therefore cannot be matched by a
		// dot-delimited namespace guess.
		if keyContainsCatalogUUID(key, catalogUUID) {
			delete(c.entries, key)
		}
	}
	c.mu.Unlock()
}

func (c *CatalogMetadataCache) nowTime() time.Time {
	if c.now == nil {
		return time.Now()
	}
	return c.now()
}

func cloneTableMetadata(metadata TableMetadata) TableMetadata {
	copyMetadata := metadata
	copyMetadata.Schemas = make([]Schema, len(metadata.Schemas))
	for i, schema := range metadata.Schemas {
		copyMetadata.Schemas[i] = schema
		copyMetadata.Schemas[i].Fields = append([]Field(nil), schema.Fields...)
	}
	copyMetadata.Snapshots = append([]Snapshot(nil), metadata.Snapshots...)
	if metadata.ManifestLists != nil {
		copyMetadata.ManifestLists = make(map[int64]string, len(metadata.ManifestLists))
		for snapshot, manifest := range metadata.ManifestLists {
			copyMetadata.ManifestLists[snapshot] = manifest
		}
	}
	return copyMetadata
}

func keyContainsCatalogUUID(key, catalogUUID string) bool {
	identity, err := decodeCanonicalIdentity(key)
	return err == nil && identity.CatalogUUID == catalogUUID
}

func decodeCanonicalIdentity(value string) (external.CatalogIdentity, error) {
	parts, err := decodeEncodedParts(value)
	if err != nil || len(parts) < 4 || parts[0] != "catalog-identity-v1" {
		return external.CatalogIdentity{}, fmt.Errorf("invalid catalog identity key")
	}
	namespaceCount := 0
	if _, err := fmt.Sscanf(parts[2], "%d", &namespaceCount); err != nil || namespaceCount < 1 || len(parts) != namespaceCount+4 {
		return external.CatalogIdentity{}, fmt.Errorf("invalid catalog identity key")
	}
	return external.NewCatalogIdentity(parts[1], parts[3:3+namespaceCount], parts[len(parts)-1])
}

func decodeEncodedParts(value string) ([]string, error) {
	var parts []string
	for offset := 0; offset < len(value); {
		colon := -1
		for i := offset; i < len(value); i++ {
			if value[i] == ':' {
				colon = i
				break
			}
		}
		if colon <= offset {
			return nil, fmt.Errorf("malformed encoded key")
		}
		var length int
		if _, err := fmt.Sscanf(value[offset:colon], "%d", &length); err != nil || length < 1 {
			return nil, fmt.Errorf("malformed encoded key")
		}
		start := colon + 1
		end := start + length
		if end > len(value) {
			return nil, fmt.Errorf("malformed encoded key")
		}
		parts = append(parts, value[start:end])
		if end == len(value) {
			return parts, nil
		}
		if value[end] != '|' {
			return nil, fmt.Errorf("malformed encoded key")
		}
		offset = end + 1
	}
	return parts, nil
}
