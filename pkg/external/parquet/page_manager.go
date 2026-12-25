// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrPageCacheCorrupt classifies an entry that cannot satisfy its key's
	// byte contract. Callers must discard and refetch it, never return it.
	ErrPageCacheCorrupt = errors.New("Parquet page cache entry is corrupt")
	// ErrObjectVersionUnavailable indicates that a cache-safe immutable object
	// identity could not be obtained. The safe policy is cache bypass.
	ErrObjectVersionUnavailable = errors.New("Parquet object version is unavailable")
	// ErrColumnarUnsupported is used by source adapters when a type cannot be
	// represented in the optional columnar payload.
	ErrColumnarUnsupported = errors.New("Parquet columnar conversion is unsupported")
)

const (
	defaultPageSize      = int64(1 << 20)
	defaultMaxCoalesce   = int64(2 << 20)
	defaultPrefetchPages = 0
)

// ObjectVersionProvider returns a trusted immutable version token. Returning
// an empty token means the object is not safely cacheable.
type ObjectVersionProvider interface {
	ObjectVersion(context.Context, string) (string, error)
}

// ReadOptions controls the opt-in page manager. The zero value preserves the
// existing one-range-per-ReadAt path.
type ReadOptions struct {
	Enabled          bool
	PageSize         int64
	MaxCoalesceBytes int64
	MaxPrefetchPages int
	Cache            *PageCache
	Scope            string
	VersionProvider  ObjectVersionProvider
}

func (o ReadOptions) normalized() ReadOptions {
	if o.PageSize <= 0 {
		o.PageSize = defaultPageSize
	}
	if o.MaxCoalesceBytes <= 0 {
		o.MaxCoalesceBytes = defaultMaxCoalesce
	}
	if o.MaxCoalesceBytes < o.PageSize {
		o.MaxCoalesceBytes = o.PageSize
	}
	if o.MaxPrefetchPages < 0 {
		o.MaxPrefetchPages = defaultPrefetchPages
	}
	return o
}

// ReadMetrics summarizes manager activity for one object read.
type ReadMetrics struct {
	RemoteRequests int64
	RemoteBytes    int64
	Prefetches     int64
	CacheHits      int64
	CacheMisses    int64
	CacheEvictions int64
}

type pageManagerMetrics struct {
	remoteRequests atomic.Int64
	remoteBytes    atomic.Int64
	prefetches     atomic.Int64
}

// PageManager provides exact ReaderAt semantics over bounded aligned pages.
// A fetch lock intentionally serializes overlapping misses: the second caller
// rechecks the cache after the first completes, which de-duplicates in-flight
// page fetches without an unbounded request registry.
type PageManager struct {
	ctx        context.Context
	cancel     context.CancelFunc
	store      ObjectStore
	key        string
	size       int64
	retries    int
	options    ReadOptions
	metrics    pageManagerMetrics
	fetchMu    sync.Mutex
	versionMu  sync.Mutex
	version    string
	versionErr error
	versionSet bool
	wg         sync.WaitGroup
}

func NewPageManager(ctx context.Context, store ObjectStore, key string, size int64, retries int, options ReadOptions) (*PageManager, error) {
	if store == nil {
		return nil, fmt.Errorf("page manager requires an object store")
	}
	if size < 0 {
		return nil, fmt.Errorf("page manager received negative object size %d", size)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	managerCtx, cancel := context.WithCancel(ctx)
	return &PageManager{ctx: managerCtx, cancel: cancel, store: store, key: key, size: size, retries: retries, options: options.normalized()}, nil
}

func (m *PageManager) Close() {
	if m == nil {
		return
	}
	m.cancel()
	m.wg.Wait()
}

func (m *PageManager) Metrics() ReadMetrics {
	if m == nil {
		return ReadMetrics{}
	}
	result := ReadMetrics{RemoteRequests: m.metrics.remoteRequests.Load(), RemoteBytes: m.metrics.remoteBytes.Load(), Prefetches: m.metrics.prefetches.Load()}
	if m.options.Cache != nil {
		stats := m.options.Cache.Stats()
		result.CacheHits, result.CacheMisses, result.CacheEvictions = stats.Hits, stats.Misses, stats.Evictions
	}
	return result
}

func (m *PageManager) ReadAt(ctx context.Context, p []byte, offset int64) (int, error) {
	if m == nil {
		return 0, io.EOF
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if offset < 0 || offset >= m.size {
		return 0, io.EOF
	}
	length := int64(len(p))
	if remaining := m.size - offset; length > remaining {
		length = remaining
	}
	if length == 0 {
		return 0, nil
	}
	if !m.options.Enabled {
		return m.directRead(ctx, p, offset, length)
	}
	pageSize := m.options.PageSize
	first := offset / pageSize * pageSize
	lastExclusive := ((offset + length + pageSize - 1) / pageSize) * pageSize
	if lastExclusive > m.size {
		lastExclusive = m.size
	}
	result := make([]byte, 0, lastExclusive-first)
	for pageOffset := first; pageOffset < lastExclusive; {
		pageEnd := pageOffset + m.options.MaxCoalesceBytes
		if pageEnd > lastExclusive {
			pageEnd = lastExclusive
		}
		data, err := m.readCoalesced(ctx, pageOffset, pageEnd)
		if err != nil {
			return 0, err
		}
		result = append(result, data...)
		pageOffset = pageEnd
	}
	start := offset - first
	copy(p, result[start:start+length])
	if m.options.MaxPrefetchPages > 0 {
		m.schedulePrefetch(lastExclusive)
	}
	if int64(len(p)) > length {
		return int(length), io.EOF
	}
	return int(length), nil
}

func (m *PageManager) directRead(ctx context.Context, p []byte, offset, length int64) (int, error) {
	data, err := m.readRemote(ctx, offset, length)
	copy(p, data)
	if err != nil {
		return len(data), err
	}
	if int64(len(p)) > length {
		return len(data), io.EOF
	}
	return len(data), nil
}

func (m *PageManager) readCoalesced(ctx context.Context, start, end int64) ([]byte, error) {
	if end <= start {
		return nil, nil
	}
	pageSize := m.options.PageSize
	first := start / pageSize * pageSize
	last := end
	// A cache-enabled manager still fetches one bounded contiguous range for
	// misses; cached pages are copied into the result without remote I/O.
	result := make([]byte, 0, end-start)
	for pageOffset := first; pageOffset < last; {
		pageEnd := minInt64(pageOffset+pageSize, m.size)
		cacheKey, cacheable := m.cacheKey(ctx, pageOffset)
		if cacheable {
			if data, ok := m.options.Cache.Get(cacheKey); ok {
				if int64(len(data)) == pageEnd-pageOffset {
					result = append(result, data...)
					pageOffset = pageEnd
					continue
				}
				m.options.Cache.Delete(cacheKey)
			}
		}
		// Gather a contiguous run of misses up to the configured coalescing
		// bound. Cache hits terminate the run so sparse access does not fetch
		// unrelated pages.
		runStart := pageOffset
		runEnd := pageEnd
		for runEnd < last && runEnd-runStart < m.options.MaxCoalesceBytes {
			nextEnd := minInt64(runEnd+pageSize, m.size)
			nextKey, nextCacheable := m.cacheKey(ctx, runEnd)
			if nextCacheable {
				if _, ok := m.options.Cache.Get(nextKey); ok {
					break
				}
			}
			if nextEnd-runStart > m.options.MaxCoalesceBytes {
				break
			}
			runEnd = nextEnd
		}
		m.fetchMu.Lock()
		// Recheck after acquiring the fetch lock to de-duplicate overlapping
		// misses. If a concurrent reader populated the first page, retry the
		// outer loop instead of issuing a duplicate request.
		if cacheable {
			if data, ok := m.options.Cache.Get(cacheKey); ok {
				if int64(len(data)) == pageEnd-pageOffset {
					m.fetchMu.Unlock()
					result = append(result, data...)
					pageOffset = pageEnd
					continue
				}
				m.options.Cache.Delete(cacheKey)
			}
		}
		data, err := m.readRemote(ctx, runStart, runEnd-runStart)
		if err == nil {
			for offset := runStart; offset < runEnd; offset += pageSize {
				partEnd := minInt64(offset+pageSize, runEnd)
				part := data[offset-runStart : partEnd-runStart]
				partKey, partCacheable := m.cacheKey(ctx, offset)
				if partCacheable {
					m.options.Cache.Put(partKey, part)
				}
				if !cacheable && offset == runStart {
					result = append(result, data...)
				} else if offset == pageOffset {
					result = append(result, part...)
				}
			}
		}
		m.fetchMu.Unlock()
		if err != nil {
			return nil, err
		}
		// The run may contain multiple pages. Append their bytes in order;
		// subsequent pages are already resident in the cache, so the next loop
		// iteration only performs a lookup.
		if !cacheable {
			pageOffset = runEnd
		} else {
			pageOffset = pageEnd
		}
	}
	return result[start-first : end-first], nil
}

func (m *PageManager) readPage(ctx context.Context, offset, length int64) ([]byte, error) {
	key, cacheable := m.cacheKey(ctx, offset)
	if cacheable {
		if data, ok := m.options.Cache.Get(key); ok {
			if int64(len(data)) == length {
				return data, nil
			}
			m.options.Cache.Delete(key)
		}
	}
	m.fetchMu.Lock()
	defer m.fetchMu.Unlock()
	if cacheable {
		if data, ok := m.options.Cache.Get(key); ok {
			if int64(len(data)) == length {
				return data, nil
			}
			m.options.Cache.Delete(key)
		}
	}
	data, err := m.readRemote(ctx, offset, length)
	if err != nil {
		return nil, err
	}
	if cacheable {
		m.options.Cache.Put(key, data)
	}
	return data, nil
}

func (m *PageManager) cacheKey(ctx context.Context, offset int64) (PageCacheKey, bool) {
	if m.options.Cache == nil || m.options.VersionProvider == nil {
		return PageCacheKey{}, false
	}
	m.versionMu.Lock()
	defer m.versionMu.Unlock()
	if !m.versionSet {
		m.version, m.versionErr = withRemoteRequest(ctx, func() (string, error) {
			return m.options.VersionProvider.ObjectVersion(ctx, m.key)
		})
		m.versionSet = true
	}
	if m.versionErr != nil || m.version == "" {
		return PageCacheKey{}, false
	}
	return PageCacheKey{ObjectKey: m.key, VersionToken: m.version, Offset: offset, PageSize: m.options.PageSize, Scope: m.options.Scope}, true
}

func (m *PageManager) readRemote(ctx context.Context, offset, length int64) ([]byte, error) {
	started := time.Now()
	data, err := retry(ctx, m.retries, func() ([]byte, error) {
		return withRemoteRequest(ctx, func() ([]byte, error) { return m.store.ReadRange(ctx, m.key, offset, length) })
	})
	_ = started // phase timing remains recorded by remoteReaderAtSeeker.
	m.metrics.remoteRequests.Add(1)
	m.metrics.remoteBytes.Add(int64(len(data)))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != length {
		return nil, io.ErrUnexpectedEOF
	}
	return data, nil
}

func (m *PageManager) schedulePrefetch(start int64) {
	if start >= m.size {
		return
	}
	for index := 0; index < m.options.MaxPrefetchPages; index++ {
		offset := start + int64(index)*m.options.PageSize
		if offset >= m.size {
			break
		}
		m.wg.Add(1)
		m.metrics.prefetches.Add(1)
		go func(pageOffset int64) {
			defer m.wg.Done()
			_, _ = m.readPage(m.ctx, pageOffset, minInt64(m.options.PageSize, m.size-pageOffset))
		}(offset)
	}
}

func minInt64(left, right int64) int64 {
	if left < right {
		return left
	}
	return right
}
