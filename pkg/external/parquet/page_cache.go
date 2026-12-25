// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"container/list"
	"sync"
	"time"
)

// PageCacheKey binds a page to an immutable object version and an isolation
// scope. An empty VersionToken is intentionally not cacheable.
type PageCacheKey struct {
	ObjectKey    string
	VersionToken string
	Offset       int64
	PageSize     int64
	Scope        string
}

type pageCacheEntry struct {
	key      PageCacheKey
	data     []byte
	lastUsed time.Time
}

// PageCacheStats is a point-in-time snapshot of bounded cache activity.
type PageCacheStats struct {
	Hits      int64
	Misses    int64
	Evictions int64
	Entries   int
	Bytes     int64
}

// PageCache is a bounded in-process LRU cache. Returned data is copied so an
// eviction or caller mutation cannot change another reader's page.
type PageCache struct {
	mu         sync.Mutex
	entries    map[PageCacheKey]*list.Element
	lru        *list.List
	maxEntries int
	maxBytes   int64
	bytes      int64
	hits       int64
	misses     int64
	evictions  int64
}

// NewPageCache creates a bounded cache. Zero/negative limits disable insertion
// while still allowing callers to use the same manager safely.
func NewPageCache(maxEntries int, maxBytes int64) *PageCache {
	return &PageCache{
		entries:    make(map[PageCacheKey]*list.Element),
		lru:        list.New(),
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
	}
}

func (c *PageCache) Get(key PageCacheKey) ([]byte, bool) {
	if c == nil || key.VersionToken == "" || key.Offset < 0 || key.PageSize <= 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.entries[key]
	if !ok {
		c.misses++
		return nil, false
	}
	entry := element.Value.(*pageCacheEntry)
	entry.lastUsed = time.Now()
	c.lru.MoveToFront(element)
	c.hits++
	return append([]byte(nil), entry.data...), true
}

func (c *PageCache) Put(key PageCacheKey, data []byte) {
	if c == nil || key.VersionToken == "" || key.Offset < 0 || key.PageSize <= 0 || len(data) == 0 {
		return
	}
	if c.maxEntries <= 0 || c.maxBytes <= 0 || int64(len(data)) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	copyData := append([]byte(nil), data...)
	if element, ok := c.entries[key]; ok {
		entry := element.Value.(*pageCacheEntry)
		c.bytes -= int64(len(entry.data))
		entry.data = copyData
		entry.lastUsed = time.Now()
		c.bytes += int64(len(copyData))
		c.lru.MoveToFront(element)
		c.evictLocked()
		return
	}
	element := c.lru.PushFront(&pageCacheEntry{key: key, data: copyData, lastUsed: time.Now()})
	c.entries[key] = element
	c.bytes += int64(len(copyData))
	c.evictLocked()
}

// Delete removes one entry, typically after a caller detects corruption or a
// version-specific invalidation condition.
func (c *PageCache) Delete(key PageCacheKey) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.entries[key]
	if !ok {
		return
	}
	entry := element.Value.(*pageCacheEntry)
	delete(c.entries, key)
	c.bytes -= int64(len(entry.data))
	c.lru.Remove(element)
}

func (c *PageCache) evictLocked() {
	for (c.maxEntries > 0 && len(c.entries) > c.maxEntries) || (c.maxBytes > 0 && c.bytes > c.maxBytes) {
		element := c.lru.Back()
		if element == nil {
			return
		}
		entry := element.Value.(*pageCacheEntry)
		delete(c.entries, entry.key)
		c.bytes -= int64(len(entry.data))
		c.lru.Remove(element)
		c.evictions++
	}
}

func (c *PageCache) Stats() PageCacheStats {
	if c == nil {
		return PageCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return PageCacheStats{Hits: c.hits, Misses: c.misses, Evictions: c.evictions, Entries: len(c.entries), Bytes: c.bytes}
}
