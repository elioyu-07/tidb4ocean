// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type countingPageStore struct {
	mu       sync.Mutex
	data     []byte
	requests []rangeCall
	version  string
	errors   int
}

func (s *countingPageStore) Size(context.Context, string) (int64, error) {
	return int64(len(s.data)), nil
}

func (s *countingPageStore) ReadRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, rangeCall{offset: offset, length: length})
	if s.errors > 0 {
		s.errors--
		return nil, errors.New("temporary read failure")
	}
	if offset < 0 || length < 0 || offset+length > int64(len(s.data)) {
		return nil, io.ErrUnexpectedEOF
	}
	return append([]byte(nil), s.data[offset:offset+length]...), nil
}

func (s *countingPageStore) ObjectVersion(context.Context, string) (string, error) {
	return s.version, nil
}

func (s *countingPageStore) requestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

func TestPageManagerCoalescesAdjacentRangesAndSlicesExactly(t *testing.T) {
	store := &countingPageStore{data: []byte("abcdefghijklmnopqrstuvwxyz"), version: "v1"}
	manager, err := NewPageManager(context.Background(), store, "object", int64(len(store.data)), 0, ReadOptions{
		Enabled:          true,
		PageSize:         8,
		MaxCoalesceBytes: 16,
	})
	require.NoError(t, err)
	defer manager.Close()
	buffer := make([]byte, 10)
	n, err := manager.ReadAt(context.Background(), buffer, 6)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, []byte("ghijklmnop"), buffer)
	require.Equal(t, []rangeCall{{offset: 0, length: 16}}, store.requests)
}

func TestPageManagerDirectFallbackPreservesReadAtEOF(t *testing.T) {
	store := &countingPageStore{data: []byte("abcdef")}
	manager, err := NewPageManager(context.Background(), store, "object", int64(len(store.data)), 0, ReadOptions{})
	require.NoError(t, err)
	defer manager.Close()
	buffer := make([]byte, 4)
	n, err := manager.ReadAt(context.Background(), buffer, 4)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 2, n)
	require.Equal(t, []byte{'e', 'f', 0, 0}, buffer)
}

func TestPageManagerVersionedCacheAndInvalidation(t *testing.T) {
	store := &countingPageStore{data: []byte("abcdefghijklmnop"), version: "v1"}
	cache := NewPageCache(2, 16)
	options := ReadOptions{Enabled: true, PageSize: 4, MaxCoalesceBytes: 4, Cache: cache, VersionProvider: store, Scope: "tenant-a"}
	manager, err := NewPageManager(context.Background(), store, "object", int64(len(store.data)), 0, options)
	require.NoError(t, err)
	buffer := make([]byte, 4)
	_, err = manager.ReadAt(context.Background(), buffer, 0)
	require.NoError(t, err)
	_, err = manager.ReadAt(context.Background(), buffer, 0)
	require.NoError(t, err)
	require.Equal(t, 1, store.requestCount())
	require.Equal(t, int64(1), manager.Metrics().CacheHits)
	manager.Close()

	store.version = "v2"
	manager, err = NewPageManager(context.Background(), store, "object", int64(len(store.data)), 0, options)
	require.NoError(t, err)
	_, err = manager.ReadAt(context.Background(), buffer, 0)
	require.NoError(t, err)
	require.Equal(t, 2, store.requestCount())
	manager.Close()
}

func TestPageCacheEvictsByEntryAndByteBounds(t *testing.T) {
	cache := NewPageCache(2, 8)
	cache.Put(PageCacheKey{ObjectKey: "o", VersionToken: "v", Offset: 0, PageSize: 4, Scope: "a"}, []byte("aaaa"))
	cache.Put(PageCacheKey{ObjectKey: "o", VersionToken: "v", Offset: 4, PageSize: 4, Scope: "a"}, []byte("bbbb"))
	_, ok := cache.Get(PageCacheKey{ObjectKey: "o", VersionToken: "v", Offset: 0, PageSize: 4, Scope: "a"})
	require.True(t, ok)
	cache.Put(PageCacheKey{ObjectKey: "o", VersionToken: "v", Offset: 8, PageSize: 4, Scope: "a"}, []byte("cccc"))
	_, ok = cache.Get(PageCacheKey{ObjectKey: "o", VersionToken: "v", Offset: 4, PageSize: 4, Scope: "a"})
	require.False(t, ok)
	_, ok = cache.Get(PageCacheKey{ObjectKey: "o", VersionToken: "v", Offset: 8, PageSize: 4, Scope: "b"})
	require.False(t, ok)
	require.GreaterOrEqual(t, cache.Stats().Evictions, int64(1))
}

func TestPageManagerDiscardsTruncatedCacheEntry(t *testing.T) {
	store := &countingPageStore{data: []byte("abcdefgh"), version: "v1"}
	cache := NewPageCache(4, 32)
	cache.Put(PageCacheKey{ObjectKey: "object", VersionToken: "v1", Offset: 0, PageSize: 4, Scope: "tenant"}, []byte("bad"))
	manager, err := NewPageManager(context.Background(), store, "object", int64(len(store.data)), 0, ReadOptions{
		Enabled: true, PageSize: 4, MaxCoalesceBytes: 4, Cache: cache, VersionProvider: store, Scope: "tenant",
	})
	require.NoError(t, err)
	defer manager.Close()
	buffer := make([]byte, 4)
	_, err = manager.ReadAt(context.Background(), buffer, 0)
	require.NoError(t, err)
	require.Equal(t, []byte("abcd"), buffer)
	require.Equal(t, 1, store.requestCount())
}

func TestPageManagerOptimizedMetricsReduceRepeatedRangeRequests(t *testing.T) {
	data := make([]byte, 16)
	for i := range data {
		data[i] = byte(i)
	}
	directStore := &countingPageStore{data: data}
	direct, err := NewPageManager(context.Background(), directStore, "object", int64(len(data)), 0, ReadOptions{})
	require.NoError(t, err)
	buffer := make([]byte, 4)
	_, err = direct.ReadAt(context.Background(), buffer, 0)
	require.NoError(t, err)
	_, err = direct.ReadAt(context.Background(), buffer, 1)
	require.NoError(t, err)
	direct.Close()

	optimizedStore := &countingPageStore{data: data, version: "v1"}
	optimized, err := NewPageManager(context.Background(), optimizedStore, "object", int64(len(data)), 0, ReadOptions{
		Enabled: true, PageSize: 8, MaxCoalesceBytes: 8, Cache: NewPageCache(4, 32), VersionProvider: optimizedStore,
	})
	require.NoError(t, err)
	_, err = optimized.ReadAt(context.Background(), buffer, 0)
	require.NoError(t, err)
	_, err = optimized.ReadAt(context.Background(), buffer, 1)
	require.NoError(t, err)
	metrics := optimized.Metrics()
	optimized.Close()
	require.Equal(t, 2, directStore.requestCount())
	require.Equal(t, int64(1), metrics.RemoteRequests)
	require.GreaterOrEqual(t, metrics.CacheHits, int64(1))
}

func TestPageManagerPrefetchIsBoundedAndStopsOnClose(t *testing.T) {
	store := &countingPageStore{data: make([]byte, 64)}
	for i := range store.data {
		store.data[i] = byte(i)
	}
	manager, err := NewPageManager(context.Background(), store, "object", int64(len(store.data)), 0, ReadOptions{
		Enabled:          true,
		PageSize:         8,
		MaxCoalesceBytes: 8,
		MaxPrefetchPages: 2,
	})
	require.NoError(t, err)
	_, err = manager.ReadAt(context.Background(), make([]byte, 8), 0)
	require.NoError(t, err)
	deadline := time.Now().Add(time.Second)
	for manager.Metrics().Prefetches < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	require.Equal(t, int64(2), manager.Metrics().Prefetches)
	manager.Close()
}

type blockingPageStore struct{}

func (blockingPageStore) Size(context.Context, string) (int64, error) { return 64, nil }

func (blockingPageStore) ReadRange(ctx context.Context, _ string, _ int64, _ int64) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestPageManagerCancellationStopsInFlightRead(t *testing.T) {
	manager, err := NewPageManager(context.Background(), blockingPageStore{}, "object", 64, 0, ReadOptions{})
	require.NoError(t, err)
	defer manager.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, readErr := manager.ReadAt(ctx, make([]byte, 8), 0)
		done <- readErr
	}()
	cancel()
	select {
	case readErr := <-done:
		require.ErrorIs(t, readErr, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("page-manager read did not stop after cancellation")
	}
}
