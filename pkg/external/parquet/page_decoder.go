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
	"sort"

	parquetformat "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
)

var ErrPageRangeUnsupported = errors.New("Parquet page-range decode unsupported")

// DecodePageRanges decodes selected row intervals for flat primitive columns.
// Complex/repeated schemas return an error and the caller falls back to the
// existing row-group decoder. Arrow's OffsetIndex is used by SeekToRow, so
// skipped pages are not downloaded by the remote ReaderAt adapter.
func (d ArrowDecoder) DecodePageRanges(ctx context.Context, key string, footer Footer, projection []int, ranges []PageReadRange) ([]external.ExternalBatch, error) {
	if len(ranges) == 0 {
		return nil, nil
	}
	// The caller transfers each selected range to this decoder. Release every
	// range on all terminal paths, including validation, cancellation, short
	// reads, and unsupported-schema fallback.
	for index := range ranges {
		if err := validatePageRangeOwnership(ranges[index].Ownership); err != nil {
			releasePageRanges(ranges)
			return nil, err
		}
		ranges[index].Ownership = PageRangeOwnershipReading
	}
	defer releasePageRanges(ranges)
	if d.Store == nil {
		return nil, fmt.Errorf("Parquet decoder requires an object store")
	}
	size := footer.MetadataOffset + int64(len(footer.Metadata)) + 8
	metadataValue, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return nil, err
	}
	metadataValue.SetSourceFileSize(size)
	source := &remoteReaderAtSeeker{ctx: ctx, store: d.Store, key: key, size: size, retries: d.Retries}
	reader, err := file.NewParquetReader(source, file.WithMetadata(metadataValue))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if projection == nil {
		// pqarrow treats a nil projection as "all columns". Preserve that
		// contract for the page-range path; otherwise a predicate-enabled scan
		// with no explicit projection would silently return zero-column rows.
		if reader.NumRowGroups() == 0 {
			return nil, fmt.Errorf("%w: Parquet file has no row groups", ErrPageRangeUnsupported)
		}
		projection = make([]int, reader.RowGroup(0).NumColumns())
		for i := range projection {
			projection[i] = i
		}
	}
	ordered := append([]PageReadRange(nil), ranges...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].RowGroup != ordered[j].RowGroup {
			return ordered[i].RowGroup < ordered[j].RowGroup
		}
		return ordered[i].RowStart < ordered[j].RowStart
	})
	var batches []external.ExternalBatch
	lastRows := make(map[int]int64)
	for _, pageRange := range ordered {
		if pageRange.RowGroup < 0 || pageRange.RowGroup >= reader.NumRowGroups() {
			return nil, fmt.Errorf("%w: row group index %d out of range", ErrPageRangeUnsupported, pageRange.RowGroup)
		}
		if err := validatePageReadRange(pageRange, size); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrPageRangeUnsupported, err)
		}
		rowGroup := reader.RowGroup(pageRange.RowGroup)
		if pageRange.ColumnOrdinal < 0 || pageRange.ColumnOrdinal >= rowGroup.NumColumns() {
			return nil, fmt.Errorf("%w: column index %d out of range", ErrPageRangeUnsupported, pageRange.ColumnOrdinal)
		}
		if pageRange.RowEnd > rowGroup.NumRows() {
			return nil, fmt.Errorf("%w: row range %d..%d exceeds row group size %d", ErrPageRangeUnsupported, pageRange.RowStart, pageRange.RowEnd, rowGroup.NumRows())
		}
		// Selection is page-granular, but callers may coalesce or retry ranges.
		// Never emit the same row twice if overlapping ranges are supplied.
		if previousEnd, ok := lastRows[pageRange.RowGroup]; ok && pageRange.RowStart < previousEnd {
			pageRange.RowStart = previousEnd
			if pageRange.RowEnd <= pageRange.RowStart {
				continue
			}
		}
		if pageRange.RowEnd <= pageRange.RowStart {
			continue
		}
		rows, err := decodeFlatRowRange(rowGroup, projection, pageRange.RowStart, pageRange.RowEnd)
		if err != nil {
			return nil, err
		}
		lastRows[pageRange.RowGroup] = pageRange.RowEnd
		if len(rows) > 0 {
			batches = append(batches, external.ExternalBatch{Rows: rows, Bytes: int64(len(rows))})
		}
	}
	return batches, nil
}

func decodeFlatRowRange(rowGroup *file.RowGroupReader, projection []int, start, end int64) ([][]types.Datum, error) {
	if start < 0 || end < start || end > rowGroup.NumRows() {
		return nil, fmt.Errorf("invalid row range %d..%d", start, end)
	}
	rowCount := int(end - start)
	columns := make([][]types.Datum, len(projection))
	for i, columnOrdinal := range projection {
		reader, err := rowGroup.Column(columnOrdinal)
		if err != nil {
			return nil, err
		}
		values, err := readPrimitiveColumnRange(reader, start, rowCount)
		_ = reader.Close()
		if err != nil {
			return nil, err
		}
		columns[i] = values
	}
	rows := make([][]types.Datum, rowCount)
	for row := range rows {
		rows[row] = make([]types.Datum, len(columns))
		for column := range columns {
			rows[row][column] = columns[column][row]
		}
	}
	return rows, nil
}

func readPrimitiveColumnRange(reader file.ColumnChunkReader, start int64, rowCount int) ([]types.Datum, error) {
	if reader.Descriptor().MaxRepetitionLevel() > 0 {
		return nil, fmt.Errorf("%w: repeated Parquet columns", ErrPageRangeUnsupported)
	}
	// Prime the column reader once so dictionary pages are configured before
	// SeekToRow resets the underlying page reader. Arrow's low-level seek path
	// otherwise may start on a dictionary-encoded data page with an empty
	// dictionary decoder.
	if !reader.HasNext() {
		return nil, reader.Err()
	}
	if err := reader.SeekToRow(start); err != nil {
		return nil, err
	}
	defs := make([]int16, rowCount)
	result := make([]types.Datum, rowCount)
	maxDef := reader.Descriptor().MaxDefinitionLevel()
	valuesRead := 0
	setValue := func(index int, value any) {
		if index >= 0 && index < len(result) {
			switch typed := value.(type) {
			case bool:
				result[index] = types.NewDatum(typed)
			case int32:
				result[index] = types.NewIntDatum(int64(typed))
			case int64:
				result[index] = types.NewIntDatum(typed)
			case float32:
				result[index] = types.NewFloat32Datum(typed)
			case float64:
				result[index] = types.NewFloat64Datum(typed)
			case []byte:
				result[index] = types.NewBytesDatum(typed)
			default:
				result[index] = types.NewDatum(typed)
			}
		}
	}
	setNullable := func(values []any, total int64, read int) {
		if maxDef == 0 {
			for i := 0; i < read && i < len(result); i++ {
				setValue(i, values[i])
			}
			return
		}
		valueIndex := 0
		for row := 0; row < int(total) && row < len(result); row++ {
			if defs[row] < maxDef {
				result[row] = types.NewDatum(nil)
				continue
			}
			if valueIndex < read {
				setValue(row, values[valueIndex])
				valueIndex++
			}
		}
	}
	switch typed := reader.(type) {
	case *file.BooleanColumnChunkReader:
		values := make([]bool, rowCount)
		total, read, err := typed.ReadBatch(int64(rowCount), values, defs, nil)
		if err != nil && err != io.EOF {
			return nil, err
		}
		anyValues := make([]any, read)
		for i := range anyValues {
			anyValues[i] = values[i]
		}
		setNullable(anyValues, total, read)
		valuesRead = read
	case *file.Int32ColumnChunkReader:
		values := make([]int32, rowCount)
		total, read, err := typed.ReadBatch(int64(rowCount), values, defs, nil)
		if err != nil && err != io.EOF {
			return nil, err
		}
		anyValues := make([]any, read)
		for i := range anyValues {
			anyValues[i] = values[i]
		}
		setNullable(anyValues, total, read)
		valuesRead = read
	case *file.Int64ColumnChunkReader:
		values := make([]int64, rowCount)
		total, read, err := typed.ReadBatch(int64(rowCount), values, defs, nil)
		if err != nil && err != io.EOF {
			return nil, err
		}
		anyValues := make([]any, read)
		for i := range anyValues {
			anyValues[i] = values[i]
		}
		setNullable(anyValues, total, read)
		valuesRead = read
	case *file.Float32ColumnChunkReader:
		values := make([]float32, rowCount)
		total, read, err := typed.ReadBatch(int64(rowCount), values, defs, nil)
		if err != nil && err != io.EOF {
			return nil, err
		}
		anyValues := make([]any, read)
		for i := range anyValues {
			anyValues[i] = values[i]
		}
		setNullable(anyValues, total, read)
		valuesRead = read
	case *file.Float64ColumnChunkReader:
		values := make([]float64, rowCount)
		total, read, err := typed.ReadBatch(int64(rowCount), values, defs, nil)
		if err != nil && err != io.EOF {
			return nil, err
		}
		anyValues := make([]any, read)
		for i := range anyValues {
			anyValues[i] = values[i]
		}
		setNullable(anyValues, total, read)
		valuesRead = read
	case *file.ByteArrayColumnChunkReader:
		values := make([]parquetformat.ByteArray, rowCount)
		total, read, err := typed.ReadBatch(int64(rowCount), values, defs, nil)
		if err != nil && err != io.EOF {
			return nil, err
		}
		anyValues := make([]any, read)
		for i := range anyValues {
			anyValues[i] = []byte(values[i])
		}
		setNullable(anyValues, total, read)
		valuesRead = read
	default:
		return nil, fmt.Errorf("%w: column type %s", ErrPageRangeUnsupported, reader.Type())
	}
	if maxDef == 0 && valuesRead < rowCount {
		return nil, io.ErrUnexpectedEOF
	}
	return result, nil
}
