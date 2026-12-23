// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package external contains the narrow in-process seam used by External Tables.
package external

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
)

// ErrCapabilityDisabled is returned before an external scan when the optional
// Lake Capability has not been enabled by the embedding TiDB instance.
var ErrCapabilityDisabled = errors.New("lake capability is disabled")

// ErrProviderNotRegistered is returned instead of silently returning an empty
// result when a table has no connector/provider installed.
var ErrProviderNotRegistered = errors.New("external table provider is not registered")

var lakeCapability atomic.Bool

// SetLakeCapabilityEnabled enables or disables External Table scans for the
// current process. The capability is disabled by default and is deliberately
// process-local for this first vertical slice; a server configuration seam can
// replace it without changing the TableProvider interface.
func SetLakeCapabilityEnabled(enabled bool) {
	lakeCapability.Store(enabled)
}

// LakeCapabilityEnabled reports whether External Table scans are enabled.
func LakeCapabilityEnabled() bool {
	return lakeCapability.Load()
}

// ExternalBatch is the TiDB-owned batch contract at the External Source seam.
// Rows are kept as datums in the mock implementation; the executor converts
// them to chunks and future connectors can provide a columnar representation
// without exposing executor internals.
type ExternalBatch struct {
	Rows [][]types.Datum
}

// BatchReader reads one external scan. Implementations must return io.EOF only
// after all rows have been delivered and must honor context cancellation.
type BatchReader interface {
	Open(context.Context) error
	Next(context.Context) (ExternalBatch, error)
	Close() error
}

// TableProvider resolves one External Table and creates its scan reader.
type TableProvider interface {
	NewReader(context.Context, *model.TableInfo) (BatchReader, error)
}

var providers sync.Map // map[int64]TableProvider

// RegisterProvider installs a provider for a table ID. It is intentionally
// process-local for the first mock vertical slice.
func RegisterProvider(tableID int64, provider TableProvider) {
	providers.Store(tableID, provider)
}

// UnregisterProvider removes a process-local provider.
func UnregisterProvider(tableID int64) {
	providers.Delete(tableID)
}

// NewReader resolves the registered provider and creates a reader for a
// statement. Provider lookup and capability checks happen at statement start.
func NewReader(ctx context.Context, tableInfo *model.TableInfo) (BatchReader, error) {
	if !LakeCapabilityEnabled() {
		return nil, ErrCapabilityDisabled
	}
	if tableInfo == nil {
		return nil, errors.New("external table metadata is nil")
	}
	value, ok := providers.Load(tableInfo.ID)
	if !ok {
		return nil, fmt.Errorf("%w: table ID %d", ErrProviderNotRegistered, tableInfo.ID)
	}
	return value.(TableProvider).NewReader(ctx, tableInfo)
}

// MockProvider is a deterministic provider for SQL integration tests.
type MockProvider struct {
	Batches []ExternalBatch
}

// NewReader implements TableProvider.
func (p MockProvider) NewReader(context.Context, *model.TableInfo) (BatchReader, error) {
	// Copy the batch slice so appending to the fixture after statement start
	// cannot change which batches an in-flight query observes.
	batches := append([]ExternalBatch(nil), p.Batches...)
	return &mockBatchReader{batches: batches}, nil
}

type mockBatchReader struct {
	batches []ExternalBatch
	idx     int
	opened  bool
}

func (r *mockBatchReader) Open(context.Context) error {
	r.idx = 0
	r.opened = true
	return nil
}

func (r *mockBatchReader) Next(ctx context.Context) (ExternalBatch, error) {
	if err := ctx.Err(); err != nil {
		return ExternalBatch{}, err
	}
	if !r.opened {
		return ExternalBatch{}, errors.New("external batch reader is not open")
	}
	if r.idx >= len(r.batches) {
		return ExternalBatch{}, io.EOF
	}
	b := r.batches[r.idx]
	r.idx++
	return b, nil
}

func (r *mockBatchReader) Close() error {
	r.opened = false
	return nil
}
