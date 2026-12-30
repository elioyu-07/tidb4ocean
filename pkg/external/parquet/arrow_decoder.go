// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
)

// ArrowDecoder is the production Parquet decoder used by the Iceberg
// connector. It keeps the object-store boundary range based: Arrow asks for
// byte ranges through remoteReaderAtSeeker instead of requiring a local file.
type ArrowDecoder struct {
	Store       ObjectStore
	BatchSize   int64
	Retries     int
	ReadOptions ReadOptions
	ReadStats   *external.ScanMetrics
	// Columnar keeps decoder output in a source-neutral columnar payload until
	// a row-oriented consumer explicitly materializes it. It is opt-in so the
	// existing Rows contract remains the default.
	Columnar bool
}

func (d ArrowDecoder) Decode(ctx context.Context, key string, footer Footer, projection []int) ([]external.ExternalBatch, error) {
	return d.decode(ctx, key, footer, projection, nil, 0)
}

// DecodeWithLimit reads only enough record batches to satisfy limit. The
// returned final batch is trimmed so callers never observe more than limit
// rows, while the underlying Parquet reader avoids opening later pages.
func (d ArrowDecoder) DecodeWithLimit(ctx context.Context, key string, footer Footer, projection []int, limit int64) ([]external.ExternalBatch, error) {
	return d.decode(ctx, key, footer, projection, nil, limit)
}

// DecodeRowGroups is the metadata-pruning variant of Decode. The requested
// row-group ordinals are validated by pqarrow before any data page is opened.
func (d ArrowDecoder) DecodeRowGroups(ctx context.Context, key string, footer Footer, projection, rowGroups []int) ([]external.ExternalBatch, error) {
	return d.decode(ctx, key, footer, projection, rowGroups, 0)
}

// DecodeRowGroupsWithLimit combines row-group pruning with decoder-side
// LIMIT, avoiding data-page reads after the limit has been reached.
func (d ArrowDecoder) DecodeRowGroupsWithLimit(ctx context.Context, key string, footer Footer, projection, rowGroups []int, limit int64) ([]external.ExternalBatch, error) {
	return d.decode(ctx, key, footer, projection, rowGroups, limit)
}

// DecodeWithFieldIDs resolves the requested logical projection against the
// physical Parquet footer. Iceberg field IDs, rather than ordinals or names,
// are the stable identity across schema evolution.
func (d ArrowDecoder) DecodeWithFieldIDs(ctx context.Context, key string, footer Footer, projection, rowGroups []int, limit int64, fieldIDs []int) ([]external.ExternalBatch, error) {
	return d.decodeWithFieldIDs(ctx, key, footer, projection, rowGroups, limit, fieldIDs, nil)
}

func (d ArrowDecoder) DecodeWithFieldIDsRequired(ctx context.Context, key string, footer Footer, projection, rowGroups []int, limit int64, fieldIDs []int, required []bool) ([]external.ExternalBatch, error) {
	return d.decodeWithFieldIDs(ctx, key, footer, projection, rowGroups, limit, fieldIDs, required)
}

func (d ArrowDecoder) decodeWithFieldIDs(ctx context.Context, key string, footer Footer, projection, rowGroups []int, limit int64, fieldIDs []int, required []bool) ([]external.ExternalBatch, error) {
	if len(fieldIDs) == 0 {
		return d.decode(ctx, key, footer, projection, rowGroups, limit)
	}
	metadataValue, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return nil, fmt.Errorf("decode Parquet metadata for %s: %w", key, err)
	}
	physicalByID := make(map[int]int, metadataValue.NumColumns())
	for physical := 0; physical < metadataValue.NumColumns(); physical++ {
		id := int(metadataValue.Schema.Column(physical).SchemaNode().FieldID())
		if id <= 0 {
			return nil, fmt.Errorf("Parquet file %s has missing field ID", key)
		}
		if _, exists := physicalByID[id]; exists {
			return nil, fmt.Errorf("Parquet file %s has duplicate field ID %d", key, id)
		}
		physicalByID[id] = physical
	}
	logical := projection
	if logical == nil {
		logical = make([]int, len(fieldIDs))
		for i := range logical {
			logical[i] = i
		}
	}
	physical := make([]int, 0, len(logical))
	outputFromPhysical := make([]int, len(logical))
	for i := range outputFromPhysical {
		outputFromPhysical[i] = -1
	}
	for i, logicalIndex := range logical {
		if logicalIndex < 0 || logicalIndex >= len(fieldIDs) {
			return nil, fmt.Errorf("invalid logical projection index %d", logicalIndex)
		}
		id := fieldIDs[logicalIndex]
		column, ok := physicalByID[id]
		if !ok {
			// Older Iceberg files may legitimately lack a newly-added optional
			// field. It is materialized as NULL below; requiredness is checked by
			// the pinned schema contract before this adapter is invoked.
			if logicalIndex < len(required) && required[logicalIndex] {
				return nil, fmt.Errorf("Parquet file %s is missing required field ID %d", key, id)
			}
			continue
		}
		outputFromPhysical[i] = len(physical)
		physical = append(physical, column)
	}
	// A projection containing only newly-added optional fields has no physical
	// column to open. Read one existing column solely as a row-count anchor;
	// its values are discarded while the requested fields remain NULL.
	if len(physical) == 0 && metadataValue.NumColumns() > 0 {
		physical = []int{0}
	}
	batches, err := d.decode(ctx, key, footer, physical, rowGroups, limit)
	if err != nil {
		return nil, err
	}
	// The vectors/rows are already in logical request order; restore the
	// logical projection metadata for downstream columnar consumers.
	for i := range batches {
		rows, materializeErr := batches[i].MaterializeRows()
		if materializeErr != nil {
			return nil, materializeErr
		}
		if len(physical) != len(logical) {
			mapped := make([][]types.Datum, len(rows))
			for row := range rows {
				mapped[row] = make([]types.Datum, len(logical))
				for logicalColumn, physicalColumn := range outputFromPhysical {
					if physicalColumn >= 0 {
						mapped[row][logicalColumn] = rows[row][physicalColumn]
					}
				}
			}
			if batches[i].Columnar != nil {
				batches[i].Columnar.Release()
				batches[i].Columnar = nil
			}
			batches[i].Rows = mapped
		}
		if batches[i].Columnar != nil {
			batches[i].Columnar.Projection = append([]int(nil), logical...)
		}
	}
	return batches, nil
}

func (d ArrowDecoder) decode(ctx context.Context, key string, footer Footer, projection, rowGroups []int, limit int64) ([]external.ExternalBatch, error) {
	if d.Store == nil {
		return nil, fmt.Errorf("Parquet decoder requires an object store")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size := footer.MetadataOffset + int64(len(footer.Metadata)) + 8
	metadataValue, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return nil, fmt.Errorf("decode Parquet metadata for %s: %w", key, err)
	}
	metadataValue.SetSourceFileSize(size)
	var manager *PageManager
	if d.ReadOptions.Enabled {
		manager, err = NewPageManager(ctx, d.Store, key, size, d.Retries, d.ReadOptions)
		if err != nil {
			return nil, err
		}
		defer func() {
			manager.Close()
			if d.ReadStats != nil {
				metrics := manager.Metrics()
				*d.ReadStats = external.ScanMetrics{
					RemoteRequests: metrics.RemoteRequests,
					RemoteBytes:    metrics.RemoteBytes,
					Prefetches:     metrics.Prefetches,
					CacheHits:      metrics.CacheHits,
					CacheMisses:    metrics.CacheMisses,
					CacheEvictions: metrics.CacheEvictions,
				}
			}
		}()
	}
	source := &remoteReaderAtSeeker{ctx: ctx, store: d.Store, key: key, size: size, retries: d.Retries, manager: manager}
	fileReader, err := file.NewParquetReader(source, file.WithMetadata(metadataValue))
	if err != nil {
		return nil, fmt.Errorf("open Parquet file %s: %w", key, err)
	}
	defer fileReader.Close()
	props := pqarrow.ArrowReadProperties{BatchSize: d.BatchSize}
	arrowReader, err := pqarrow.NewFileReader(fileReader, props, memory.DefaultAllocator)
	if err != nil {
		return nil, fmt.Errorf("create Parquet Arrow reader for %s: %w", key, err)
	}
	records, err := arrowReader.GetRecordReader(ctx, projection, rowGroups)
	if err != nil {
		return nil, fmt.Errorf("select Parquet columns for %s: %w", key, err)
	}
	// GetRecordReader returns a ref-counted reader. Release the initial
	// reference after the final record has been converted.
	defer records.Release()

	var batches []external.ExternalBatch
	var decodedRows int64
	for records.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		record := records.Record()
		started := time.Now()
		batch, err := recordBatchToExternal(record, d.Columnar, projection)
		external.RecordScanPhase(ctx, external.ScanPhaseConvert, time.Since(started))
		if err != nil {
			return nil, fmt.Errorf("convert Parquet batch for %s: %w", key, err)
		}
		if limit > 0 {
			// LIMIT trimming needs a row view for the final batch. The normal
			// columnar path stays lazy when no decoder-side limit is requested.
			if _, materializeErr := batch.MaterializeRows(); materializeErr != nil {
				return nil, fmt.Errorf("materialize limited Parquet batch for %s: %w", key, materializeErr)
			}
			batch.Columnar = nil
			remaining := limit - decodedRows
			if remaining <= 0 {
				break
			}
			if int64(len(batch.Rows)) > remaining {
				batch.Rows = batch.Rows[:remaining]
			}
		}
		batches = append(batches, batch)
		rowCount := int64(len(batch.Rows))
		if batch.Columnar != nil && batch.Columnar.RowCount > 0 {
			rowCount = int64(batch.Columnar.RowCount)
		}
		decodedRows += rowCount
		if limit > 0 && decodedRows >= limit {
			break
		}
	}
	if err := records.Err(); err != nil && err != io.EOF {
		return nil, fmt.Errorf("read Parquet rows for %s: %w", key, err)
	}
	return batches, nil
}

// ScanMetrics implements the optional external metrics provider. ReadStats is
// a caller-owned pointer so an ArrowDecoder value can still publish metrics
// after its statement-scoped page manager closes.
func (d ArrowDecoder) ScanMetrics() external.ScanMetrics {
	if d.ReadStats == nil {
		return external.ScanMetrics{}
	}
	return *d.ReadStats
}

func recordBatchToExternal(record arrow.Record, columnar bool, projection []int) (external.ExternalBatch, error) {
	rowCount := int(record.NumRows())
	columnCount := int(record.NumCols())
	if columnar {
		vectors := make([]external.ColumnVector, columnCount)
		for col := 0; col < columnCount; col++ {
			vector, err := columnVectorFromArrow(record.Column(col))
			if err != nil {
				return external.ExternalBatch{}, fmt.Errorf("column %d: %w", col, err)
			}
			vectors[col] = vector
		}
		batch, err := external.NewTypedColumnarBatch(rowCount, vectors, projection, "", "")
		if err != nil {
			return external.ExternalBatch{}, err
		}
		return external.ExternalBatch{Columnar: batch, Bytes: batch.Bytes}, nil
	}
	// Keep all Datum values in one backing array. A per-row allocation is
	// disproportionately expensive for wide scans (100k rows creates 100k
	// small heap objects) and provides no ownership benefit because the batch
	// already owns the converted values.
	values := make([]types.Datum, rowCount*columnCount)
	rows := make([][]types.Datum, rowCount)
	var bytes int64
	for row := range rows {
		start := row * columnCount
		rows[row] = values[start : start+columnCount]
		for col := 0; col < columnCount; col++ {
			value, err := arrowDatum(record.Column(col), row)
			if err != nil {
				return external.ExternalBatch{}, fmt.Errorf("column %d row %d: %w", col, row, err)
			}
			rows[row][col] = value
			bytes += value.EstimatedMemUsage()
		}
	}
	return external.ExternalBatch{Rows: rows, Bytes: bytes}, nil
}

func columnVectorFromArrow(values arrow.Array) (external.ColumnVector, error) {
	rowCount := values.Len()
	validity := arrowValidity(values)
	var vector external.ColumnVector
	switch values.DataType().ID() {
	case arrow.BOOL:
		items := make([]bool, rowCount)
		arrayValues := values.(*array.Boolean)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewBoolColumnVector(items, validity)
	case arrow.INT8:
		items := make([]int64, rowCount)
		arrayValues := values.(*array.Int8)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = int64(arrayValues.Value(row))
			}
		}
		vector = external.NewInt64ColumnVector(items, validity)
	case arrow.INT16:
		items := make([]int64, rowCount)
		arrayValues := values.(*array.Int16)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = int64(arrayValues.Value(row))
			}
		}
		vector = external.NewInt64ColumnVector(items, validity)
	case arrow.INT32:
		items := make([]int64, rowCount)
		arrayValues := values.(*array.Int32)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = int64(arrayValues.Value(row))
			}
		}
		vector = external.NewInt64ColumnVector(items, validity)
	case arrow.INT64:
		items := make([]int64, rowCount)
		arrayValues := values.(*array.Int64)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewInt64ColumnVector(items, validity)
	case arrow.UINT8:
		items := make([]uint64, rowCount)
		arrayValues := values.(*array.Uint8)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = uint64(arrayValues.Value(row))
			}
		}
		vector = external.NewUint64ColumnVector(items, validity)
	case arrow.UINT16:
		items := make([]uint64, rowCount)
		arrayValues := values.(*array.Uint16)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = uint64(arrayValues.Value(row))
			}
		}
		vector = external.NewUint64ColumnVector(items, validity)
	case arrow.UINT32:
		items := make([]uint64, rowCount)
		arrayValues := values.(*array.Uint32)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = uint64(arrayValues.Value(row))
			}
		}
		vector = external.NewUint64ColumnVector(items, validity)
	case arrow.UINT64:
		items := make([]uint64, rowCount)
		arrayValues := values.(*array.Uint64)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewUint64ColumnVector(items, validity)
	case arrow.FLOAT32:
		items := make([]float32, rowCount)
		arrayValues := values.(*array.Float32)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewFloat32ColumnVector(items, validity)
	case arrow.FLOAT64:
		items := make([]float64, rowCount)
		arrayValues := values.(*array.Float64)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewFloat64ColumnVector(items, validity)
	case arrow.STRING:
		items := make([]string, rowCount)
		arrayValues := values.(*array.String)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewStringColumnVector(items, validity)
	case arrow.LARGE_STRING:
		items := make([]string, rowCount)
		arrayValues := values.(*array.LargeString)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = arrayValues.Value(row)
			}
		}
		vector = external.NewStringColumnVector(items, validity)
	case arrow.BINARY:
		items := make([][]byte, rowCount)
		arrayValues := values.(*array.Binary)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = append([]byte(nil), arrayValues.Value(row)...)
			}
		}
		vector = external.NewBytesColumnVector(items, validity)
	case arrow.LARGE_BINARY:
		items := make([][]byte, rowCount)
		arrayValues := values.(*array.LargeBinary)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = append([]byte(nil), arrayValues.Value(row)...)
			}
		}
		vector = external.NewBytesColumnVector(items, validity)
	case arrow.FIXED_SIZE_BINARY:
		items := make([][]byte, rowCount)
		arrayValues := values.(*array.FixedSizeBinary)
		for row := 0; row < rowCount; row++ {
			if len(validity) == 0 || validity[row] {
				items[row] = append([]byte(nil), arrayValues.Value(row)...)
			}
		}
		vector = external.NewBytesColumnVector(items, validity)
	default:
		return external.ColumnVector{}, fmt.Errorf("%w: %s", ErrColumnarUnsupported, values.DataType())
	}
	vector.Provenance = values.DataType().String()
	if len(validity) > 0 {
		vector.Bytes += int64(len(validity))
	}
	return vector, nil
}

func arrowValidity(values arrow.Array) []bool {
	if values.NullN() == 0 {
		return nil
	}
	validity := make([]bool, values.Len())
	for row := range validity {
		validity[row] = !values.IsNull(row)
	}
	return validity
}

func arrowDatum(values arrow.Array, row int) (types.Datum, error) {
	if values.IsNull(row) {
		return types.NewDatum(nil), nil
	}
	switch values.DataType().ID() {
	case arrow.BOOL:
		return types.NewDatum(values.(*array.Boolean).Value(row)), nil
	case arrow.INT8:
		return types.NewIntDatum(int64(values.(*array.Int8).Value(row))), nil
	case arrow.INT16:
		return types.NewIntDatum(int64(values.(*array.Int16).Value(row))), nil
	case arrow.INT32:
		return types.NewIntDatum(int64(values.(*array.Int32).Value(row))), nil
	case arrow.INT64:
		return types.NewIntDatum(values.(*array.Int64).Value(row)), nil
	case arrow.UINT8:
		return types.NewUintDatum(uint64(values.(*array.Uint8).Value(row))), nil
	case arrow.UINT16:
		return types.NewUintDatum(uint64(values.(*array.Uint16).Value(row))), nil
	case arrow.UINT32:
		return types.NewUintDatum(uint64(values.(*array.Uint32).Value(row))), nil
	case arrow.UINT64:
		return types.NewUintDatum(values.(*array.Uint64).Value(row)), nil
	case arrow.FLOAT32:
		return types.NewFloat32Datum(values.(*array.Float32).Value(row)), nil
	case arrow.FLOAT64:
		return types.NewFloat64Datum(values.(*array.Float64).Value(row)), nil
	case arrow.STRING:
		return types.NewStringDatum(values.(*array.String).Value(row)), nil
	case arrow.LARGE_STRING:
		return types.NewStringDatum(values.(*array.LargeString).Value(row)), nil
	case arrow.BINARY:
		return types.NewBytesDatum(values.(*array.Binary).Value(row)), nil
	case arrow.LARGE_BINARY:
		return types.NewBytesDatum(values.(*array.LargeBinary).Value(row)), nil
	case arrow.FIXED_SIZE_BINARY:
		return types.NewBytesDatum(values.(*array.FixedSizeBinary).Value(row)), nil
	default:
		return types.Datum{}, fmt.Errorf("%w: %s", ErrColumnarUnsupported, values.DataType())
	}
}

// remoteReaderAtSeeker provides the ReaderAtSeeker required by Arrow while
// preserving the context and range-read semantics of ObjectStore.
type remoteReaderAtSeeker struct {
	ctx     context.Context
	store   ObjectStore
	key     string
	size    int64
	mu      sync.Mutex
	pos     int64
	retries int
	manager *PageManager
}

func (r *remoteReaderAtSeeker) Read(p []byte) (int, error) {
	r.mu.Lock()
	pos := r.pos
	r.mu.Unlock()
	n, err := r.ReadAt(p, pos)
	r.mu.Lock()
	r.pos += int64(n)
	r.mu.Unlock()
	return n, err
}

func (r *remoteReaderAtSeeker) ReadAt(p []byte, offset int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if offset < 0 || offset >= r.size {
		return 0, io.EOF
	}
	length := int64(len(p))
	if remaining := r.size - offset; length > remaining {
		length = remaining
	}
	started := time.Now()
	if r.manager != nil {
		n, err := r.manager.ReadAt(r.ctx, p, offset)
		external.RecordScanPhase(r.ctx, external.ScanPhaseRead, time.Since(started))
		return n, err
	}
	data, err := retry(r.ctx, r.retries, func() ([]byte, error) {
		return withRemoteRequest(r.ctx, func() ([]byte, error) {
			return r.store.ReadRange(r.ctx, r.key, offset, length)
		})
	})
	external.RecordScanPhase(r.ctx, external.ScanPhaseRead, time.Since(started))
	copy(p, data)
	if err != nil {
		return len(data), err
	}
	if len(data) != int(length) {
		return len(data), io.ErrUnexpectedEOF
	}
	if len(data) < len(p) {
		return len(data), io.EOF
	}
	return len(data), nil
}

func (r *remoteReaderAtSeeker) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.pos + offset
	case io.SeekEnd:
		next = r.size + offset
	default:
		return r.pos, fmt.Errorf("invalid seek whence %d", whence)
	}
	if next < 0 {
		return r.pos, fmt.Errorf("negative seek position %d", next)
	}
	r.pos = next
	return next, nil
}
