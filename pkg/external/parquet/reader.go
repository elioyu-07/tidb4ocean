// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package parquet provides the in-process range-read and BatchReader seam for
// Iceberg-selected Parquet objects.
package parquet

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
)

var (
	ErrInvalidFooter = errors.New("invalid Parquet footer")
	ErrObjectRead    = errors.New("Parquet object read failed")
	ErrTransient     = errors.New("transient object-store failure")
)

// ObjectStore is the narrow S3-compatible adapter needed by the reader.
type ObjectStore interface {
	Size(context.Context, string) (int64, error)
	ReadRange(context.Context, string, int64, int64) ([]byte, error)
}

// Footer contains the located Parquet metadata bytes and their file offset.
type Footer struct {
	MetadataOffset int64
	Metadata       []byte
}

// ReadFooter performs the Parquet tail range read and validates PAR1 framing.
func ReadFooter(ctx context.Context, store ObjectStore, key string, retries int) (Footer, error) {
	size, err := retry(ctx, retries, func() (int64, error) {
		return withRemoteRequest(ctx, func() (int64, error) { return store.Size(ctx, key) })
	})
	if err != nil {
		if ctx.Err() != nil {
			return Footer{}, ctx.Err()
		}
		return Footer{}, fmt.Errorf("%w: size %s: %w", ErrObjectRead, key, err)
	}
	if size < 8 {
		return Footer{}, fmt.Errorf("%w: object %s is %d bytes", ErrInvalidFooter, key, size)
	}
	tail, err := retry(ctx, retries, func() ([]byte, error) {
		return withRemoteRequest(ctx, func() ([]byte, error) { return store.ReadRange(ctx, key, size-8, 8) })
	})
	if err != nil {
		if ctx.Err() != nil {
			return Footer{}, ctx.Err()
		}
		return Footer{}, fmt.Errorf("%w: footer %s: %w", ErrObjectRead, key, err)
	}
	if len(tail) != 8 || string(tail[4:]) != "PAR1" {
		return Footer{}, fmt.Errorf("%w: missing PAR1 magic for %s", ErrInvalidFooter, key)
	}
	metadataLen := int64(binary.LittleEndian.Uint32(tail[:4]))
	metadataOffset := size - 8 - metadataLen
	if metadataOffset < 4 {
		return Footer{}, fmt.Errorf("%w: metadata length %d for %s", ErrInvalidFooter, metadataLen, key)
	}
	metadata, err := retry(ctx, retries, func() ([]byte, error) {
		return withRemoteRequest(ctx, func() ([]byte, error) {
			return store.ReadRange(ctx, key, metadataOffset, metadataLen)
		})
	})
	if err != nil {
		if ctx.Err() != nil {
			return Footer{}, ctx.Err()
		}
		return Footer{}, fmt.Errorf("%w: metadata %s: %w", ErrObjectRead, key, err)
	}
	if int64(len(metadata)) != metadataLen {
		return Footer{}, fmt.Errorf("%w: short metadata for %s", ErrInvalidFooter, key)
	}
	return Footer{MetadataOffset: metadataOffset, Metadata: metadata}, nil
}

func withRemoteRequest[T any](ctx context.Context, operation func() (T, error)) (T, error) {
	if externalscan.RemotePermitHeld(ctx) {
		return operation()
	}
	budget, ok := externalscan.BudgetFromContext(ctx)
	if !ok {
		return operation()
	}
	release, err := budget.Acquire(ctx, externalscan.ResourceRemoteRequests, 1)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return operation()
}

// Decoder converts one selected Parquet object into ExternalBatch values. The
// default production implementation can be backed by Arrow's parquet reader;
// tests and future connectors can inject a decoder without changing lifecycle.
type Decoder interface {
	Decode(context.Context, string, Footer, []int) ([]external.ExternalBatch, error)
}

// Reader reads selected objects and presents common ExternalBatch lifecycle.
type PushdownOptions struct {
	Projection []int
	Filter     func([]types.Datum) (bool, error)
	Limit      int64
}

type Reader struct {
	store      ObjectStore
	files      []string
	projection []int
	decoder    Decoder
	retries    int
	batches    []external.ExternalBatch
	idx        int
	opened     bool
	metrics    external.ScanMetrics
	filter     func([]types.Datum) (bool, error)
	limit      int64
	delivered  int64
	fileIdx    int
	mu         sync.Mutex
}

func NewReader(store ObjectStore, files []string, projection []int, decoder Decoder, retries int) *Reader {
	return NewReaderWithPushdown(store, files, PushdownOptions{Projection: projection}, decoder, retries)
}

// NewReaderWithPushdown applies connector-approved projection/filter/limit
// operations at the Parquet batch seam. The filter callback is deliberately
// connector-owned; TiDB residual evaluation remains separate and authoritative.
func NewReaderWithPushdown(store ObjectStore, files []string, options PushdownOptions, decoder Decoder, retries int) *Reader {
	return &Reader{store: store, files: append([]string(nil), files...), projection: append([]int(nil), options.Projection...), decoder: decoder, retries: retries, filter: options.Filter, limit: options.Limit}
}

func (r *Reader) Open(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.store == nil || r.decoder == nil {
		return errors.New("Parquet reader requires object store and decoder")
	}
	r.batches = nil
	r.idx = 0
	r.fileIdx = 0
	r.delivered = 0
	r.metrics = external.ScanMetrics{SelectedFiles: int64(len(r.files))}
	r.opened = true
	return nil
}

func (r *Reader) Next(ctx context.Context) (external.ExternalBatch, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return external.ExternalBatch{}, err
	}
	if !r.opened {
		return external.ExternalBatch{}, errors.New("Parquet reader is not open")
	}
	for r.idx >= len(r.batches) {
		if r.fileIdx >= len(r.files) {
			return external.ExternalBatch{}, io.EOF
		}
		key := r.files[r.fileIdx]
		r.fileIdx++
		started := time.Now()
		footer, err := ReadFooter(ctx, r.store, key, r.retries)
		external.RecordScanPhase(ctx, external.ScanPhaseFooter, time.Since(started))
		if err != nil {
			return external.ExternalBatch{}, err
		}
		started = time.Now()
		batches, err := r.decoder.Decode(ctx, key, footer, r.projection)
		external.RecordScanPhase(ctx, external.ScanPhaseDecode, time.Since(started))
		if err != nil {
			return external.ExternalBatch{}, err
		}
		filtered := make([]external.ExternalBatch, 0, len(batches))
		acceptedRows := r.delivered
		limitReached := false
		for _, batch := range batches {
			rows := make([][]types.Datum, 0, len(batch.Rows))
			for _, row := range batch.Rows {
				if r.limit > 0 && acceptedRows >= r.limit {
					limitReached = true
					break
				}
				keep := true
				if r.filter != nil {
					keep, err = r.filter(row)
					if err != nil {
						return external.ExternalBatch{}, err
					}
				}
				if keep {
					rows = append(rows, row)
					acceptedRows++
				}
			}
			if len(rows) > 0 {
				batch.Rows = rows
				filtered = append(filtered, batch)
			}
			if limitReached {
				break
			}
		}
		r.batches = filtered
		r.idx = 0
		if limitReached {
			r.fileIdx = len(r.files)
		}
		r.metrics.ReadFiles++
		for _, batch := range filtered {
			r.metrics.Rows += int64(len(batch.Rows))
			for _, row := range batch.Rows {
				for _, datum := range row {
					r.metrics.Bytes += datum.EstimatedMemUsage()
				}
			}
		}
	}
	batch := r.batches[r.idx]
	r.idx++
	r.delivered += int64(len(batch.Rows))
	return batch, nil
}

func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.opened = false
	r.batches = nil
	r.idx = 0
	r.fileIdx = 0
	return nil
}

func (r *Reader) ScanMetrics() external.ScanMetrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.metrics
}

func retry[T any](ctx context.Context, attempts int, operation func() (T, error)) (T, error) {
	var zero T
	if attempts < 0 {
		attempts = 0
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		value, err := operation()
		if err == nil {
			return value, nil
		}
		if !errors.Is(err, ErrTransient) || attempt >= attempts {
			return zero, err
		}
		external.RecordScanRetry(ctx)
	}
}

var _ external.BatchReader = (*Reader)(nil)
