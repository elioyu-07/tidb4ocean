// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"

	parquetformat "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
)

// IndexMetadataSet is the validated optional metadata for one column chunk.
// It deliberately contains connector-neutral values; Arrow/Parquet concrete
// index types remain private to this package.
type IndexMetadataSet struct {
	ColumnOrdinal int
	PhysicalType  parquetformat.Type
	Source        string
	Dictionary    []any
	Bloom         BloomFilter
	ColumnPages   []PageMetadata
	OffsetPages   []PageMetadata
	Validated     bool
}

// PageIndexEntry is a normalized page bound/location pair. PageMetadata is an
// alias retained in RowGroupColumnMetadata for backwards-compatible pruning
// tests; both names carry the same validated representation.
type PageIndexEntry struct {
	PageOrdinal      int
	FirstRow         int64
	CompressedOffset int64
	CompressedSize   int64
	HasMinMax        bool
	Min              any
	Max              any
	NullOnly         bool
}

type PageMetadata = PageIndexEntry

// IndexPruningDecision is a redacted decision record suitable for diagnostics.
type IndexPruningDecision struct {
	Source            string
	Decision          string
	UnitKind          string
	UnitOrdinal       int
	PredicateKind     string
	Reason            string
	SnapshotID        string
	SchemaFingerprint string
}

// PageReadRange identifies a validated remote range selected for one or more
// pages. Ownership is tracked by the caller's lifecycle adapter.
type PageReadRange struct {
	Offset        int64
	Length        int64
	RowStart      int64
	RowEnd        int64
	RowGroup      int
	ColumnOrdinal int
	Ownership     string
	SnapshotID    string
}

const (
	// PageRangeOwnershipQueued is the state emitted by page selection before
	// the decoder takes ownership of the range.
	PageRangeOwnershipQueued = "queued"
	// PageRangeOwnershipReading is the short-lived decoder-owned state.
	PageRangeOwnershipReading = "reading"
	// PageRangeOwnershipReleased is terminal. A released range must not be
	// reused for another decode attempt.
	PageRangeOwnershipReleased = "released"
)

func validatePageRangeOwnership(state string) error {
	switch state {
	case "", PageRangeOwnershipQueued, PageRangeOwnershipReading:
		return nil
	case PageRangeOwnershipReleased:
		return fmt.Errorf("%w: page range ownership already released", ErrPageRangeUnsupported)
	default:
		return fmt.Errorf("%w: unknown page range ownership %q", ErrPageRangeUnsupported, state)
	}
}

func releasePageRanges(ranges []PageReadRange) {
	for index := range ranges {
		ranges[index].Ownership = PageRangeOwnershipReleased
	}
}

// LoadIndexMetadata reads optional indexes from a real Parquet object. Missing
// optional indexes return a validated-but-empty result; malformed indexes
// return an error so the caller can retain the affected work conservatively.
func LoadIndexMetadata(ctx context.Context, store ObjectStore, key string, footer Footer, retries int, rowGroup int, column int) (IndexMetadataSet, error) {
	if err := ctx.Err(); err != nil {
		return IndexMetadataSet{}, err
	}
	if store == nil {
		return IndexMetadataSet{}, fmt.Errorf("Parquet index reader requires an object store")
	}
	metadataValue, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return IndexMetadataSet{}, fmt.Errorf("decode Parquet metadata: %w", err)
	}
	size := footer.MetadataOffset + int64(len(footer.Metadata)) + 8
	metadataValue.SetSourceFileSize(size)
	source := &remoteReaderAtSeeker{ctx: ctx, store: store, key: key, size: size, retries: retries}
	reader, err := file.NewParquetReader(source, file.WithMetadata(metadataValue))
	if err != nil {
		return IndexMetadataSet{}, err
	}
	defer reader.Close()
	return loadIndexMetadataFromReader(reader, metadataValue, size, rowGroup, column)
}

// loadIndexMetadataFromReader reuses one Arrow file reader across all columns
// and row groups of an object. Creating a reader per optional index used to
// repeat footer/page-index setup and dominated selective scans.
func loadIndexMetadataFromReader(reader *file.Reader, metadataValue *metadata.FileMetaData, size int64, rowGroup int, column int) (IndexMetadataSet, error) {
	if rowGroup < 0 || rowGroup >= reader.NumRowGroups() {
		return IndexMetadataSet{}, fmt.Errorf("row group index %d out of range", rowGroup)
	}
	rg := reader.RowGroup(rowGroup)
	if column < 0 || column >= rg.NumColumns() {
		return IndexMetadataSet{}, fmt.Errorf("column index %d out of range", column)
	}
	columnReader, err := rg.Column(column)
	if err != nil {
		return IndexMetadataSet{}, err
	}
	physicalType := columnReader.Descriptor().PhysicalType()
	result := IndexMetadataSet{ColumnOrdinal: column, PhysicalType: physicalType, Source: "footer", Validated: true}
	defer columnReader.Close()

	// Dictionary pages are optional. A dictionary miss is only used as a
	// negative proof by evaluateMetadataPredicate.  A dictionary page is not a
	// complete value domain when a writer fell back to plain-encoded data pages,
	// so require encoding statistics proving every data page is dictionary
	// encoded before exposing the values to the pruning layer.
	pageReader, err := rg.GetColumnPageReader(column)
	if err != nil {
		return IndexMetadataSet{}, err
	}
	defer pageReader.Close()
	if dictionaryEncodingSafe(metadataValue, rowGroup, column) {
		if dictionaryPage, dictErr := safeDictionaryPage(pageReader); dictErr == nil && dictionaryPage != nil {
			values, decodeErr := decodeDictionaryValuesWithTypeLength(dictionaryPage.Data(), int(dictionaryPage.NumValues()), physicalType, columnReader.Descriptor().TypeLength())
			if decodeErr == nil {
				result.Dictionary = values
				if len(values) > 0 {
					result.Source = "dictionary"
				}
			}
			dictionaryPage.Release()
		}
	}

	// Bloom filters are stored at column-chunk granularity. Arrow validates the
	// header and hash strategy before returning the filter implementation.
	bloomReader, err := reader.GetBloomFilterReader().RowGroup(rowGroup)
	if err != nil {
		return IndexMetadataSet{}, err
	}
	if bloom, bloomErr := bloomReader.GetColumnBloomFilter(column); bloomErr != nil {
		return IndexMetadataSet{}, bloomErr
	} else if bloom != nil {
		result.Bloom = bloomAdapter{filter: bloom, physicalType: physicalType, typeLength: columnReader.Descriptor().TypeLength()}
		if result.Source == "footer" {
			result.Source = "bloom"
		}
	}

	// ColumnIndex and OffsetIndex are optional and lazily loaded through Arrow's
	// range reader. Unknown pages remain uncertain to the caller.
	pageIndexReader, err := reader.GetPageIndexReader().RowGroup(rowGroup)
	if err != nil {
		return IndexMetadataSet{}, err
	}
	if pageIndexReader != nil {
		columnIndex, columnErr := pageIndexReader.GetColumnIndex(column)
		offsetIndex, offsetErr := pageIndexReader.GetOffsetIndex(column)
		if columnErr != nil {
			return IndexMetadataSet{}, columnErr
		}
		if offsetErr != nil {
			return IndexMetadataSet{}, offsetErr
		}
		var normalizeErr error
		result.OffsetPages, normalizeErr = normalizeOffsetIndex(offsetIndex)
		if normalizeErr != nil {
			return IndexMetadataSet{}, normalizeErr
		}
		result.ColumnPages, normalizeErr = normalizeColumnIndex(columnIndex, physicalType)
		if normalizeErr != nil {
			return IndexMetadataSet{}, normalizeErr
		}
		if len(result.ColumnPages) != len(result.OffsetPages) {
			return IndexMetadataSet{}, fmt.Errorf("Parquet page index length mismatch: column=%d offset=%d", len(result.ColumnPages), len(result.OffsetPages))
		}
		if len(result.OffsetPages) > 0 {
			if result.OffsetPages[0].FirstRow != 0 {
				return IndexMetadataSet{}, fmt.Errorf("Parquet OffsetIndex must begin at row 0, got %d", result.OffsetPages[0].FirstRow)
			}
			for i, page := range result.OffsetPages {
				if page.FirstRow >= rg.NumRows() {
					return IndexMetadataSet{}, fmt.Errorf("Parquet OffsetIndex page %d starts at row %d outside row group size %d", i, page.FirstRow, rg.NumRows())
				}
				if page.CompressedOffset > size || page.CompressedSize > size-page.CompressedOffset {
					return IndexMetadataSet{}, fmt.Errorf("Parquet OffsetIndex page %d exceeds object size", i)
				}
			}
		}
		for i := range result.ColumnPages {
			result.ColumnPages[i].PageOrdinal = i
			result.ColumnPages[i].FirstRow = result.OffsetPages[i].FirstRow
			result.ColumnPages[i].CompressedOffset = result.OffsetPages[i].CompressedOffset
			result.ColumnPages[i].CompressedSize = result.OffsetPages[i].CompressedSize
		}
		if len(result.ColumnPages) > 0 || len(result.OffsetPages) > 0 {
			result.Source = "page_index"
		}
	}
	return result, nil
}

func dictionaryEncodingSafe(fileMetadata *metadata.FileMetaData, rowGroup, column int) bool {
	if fileMetadata == nil || rowGroup < 0 || rowGroup >= fileMetadata.NumRowGroups() {
		return false
	}
	chunk, err := fileMetadata.RowGroup(rowGroup).ColumnChunk(column)
	if err != nil || !chunk.HasDictionaryPage() {
		return false
	}
	stats := chunk.EncodingStats()
	if len(stats) == 0 {
		return false
	}
	seenData := false
	for _, stat := range stats {
		if stat.PageType.String() != "DATA_PAGE" && stat.PageType.String() != "DATA_PAGE_V2" {
			continue
		}
		seenData = true
		if stat.Encoding != parquetformat.Encodings.PlainDict && stat.Encoding != parquetformat.Encodings.RLEDict {
			return false
		}
	}
	return seenData
}

func safeDictionaryPage(reader file.PageReader) (page *file.DictionaryPage, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("decode dictionary page: %v", recovered)
		}
	}()
	return reader.GetDictionaryPage()
}

type bloomAdapter struct {
	filter       metadata.BloomFilter
	physicalType parquetformat.Type
	typeLength   int
}

func (b bloomAdapter) MayContain(value any) bool {
	if b.filter == nil {
		return true
	}
	encoded, ok := encodeBloomValue(value, b.physicalType)
	if !ok {
		return true
	}
	if b.physicalType == parquetformat.Types.FixedLenByteArray && b.typeLength > 0 && len(encoded) != b.typeLength {
		return true
	}
	return b.filter.CheckHash(b.filter.Hasher().Sum64(encoded))
}

func encodeBloomValue(value any, physicalType parquetformat.Type) ([]byte, bool) {
	switch physicalType {
	case parquetformat.Types.Boolean:
		v, ok := value.(bool)
		if !ok {
			return nil, false
		}
		if v {
			return []byte{1}, true
		}
		return []byte{0}, true
	case parquetformat.Types.Int32:
		v, ok := toInt64(value)
		if !ok || v < math.MinInt32 || v > math.MaxInt32 {
			return nil, false
		}
		buf := make([]byte, 4)
		binary.LittleEndian.PutUint32(buf, uint32(int32(v)))
		return buf, true
	case parquetformat.Types.Int64:
		v, ok := toInt64(value)
		if !ok {
			return nil, false
		}
		buf := make([]byte, 8)
		binary.LittleEndian.PutUint64(buf, uint64(v))
		return buf, true
	case parquetformat.Types.Float:
		v, ok := toFloat64(value)
		if !ok {
			return nil, false
		}
		buf := make([]byte, 4)
		binary.LittleEndian.PutUint32(buf, math.Float32bits(float32(v)))
		return buf, true
	case parquetformat.Types.Double:
		v, ok := toFloat64(value)
		if !ok {
			return nil, false
		}
		buf := make([]byte, 8)
		binary.LittleEndian.PutUint64(buf, math.Float64bits(v))
		return buf, true
	case parquetformat.Types.ByteArray, parquetformat.Types.FixedLenByteArray:
		switch v := value.(type) {
		case []byte:
			return append([]byte(nil), v...), true
		case string:
			return []byte(v), true
		default:
			return nil, false
		}
	default:
		return nil, false
	}
}

func normalizeColumnIndex(index metadata.ColumnIndex, physicalType parquetformat.Type) ([]PageMetadata, error) {
	if index == nil {
		return nil, nil
	}
	nullPages := index.GetNullPages()
	mins, maxs := index.GetMinValues(), index.GetMaxValues()
	if len(mins) != len(nullPages) || len(maxs) != len(nullPages) {
		return nil, fmt.Errorf("Parquet ColumnIndex arrays have inconsistent lengths: null=%d min=%d max=%d", len(nullPages), len(mins), len(maxs))
	}
	result := make([]PageMetadata, 0, len(nullPages))
	for i := range nullPages {
		page := PageMetadata{PageOrdinal: i, NullOnly: i < len(nullPages) && nullPages[i]}
		if i < len(mins) && i < len(maxs) && !page.NullOnly {
			min, minOK := decodePlainValue(mins[i], physicalType)
			max, maxOK := decodePlainValue(maxs[i], physicalType)
			if minOK && maxOK {
				page.HasMinMax, page.Min, page.Max = true, min, max
			}
		}
		result = append(result, page)
		if page.HasMinMax && compareMetadataValues(page.Min, page.Max) > 0 {
			return nil, fmt.Errorf("Parquet ColumnIndex page %d has reversed bounds", i)
		}
	}
	return result, nil
}

func normalizeOffsetIndex(index metadata.OffsetIndex) ([]PageMetadata, error) {
	if index == nil {
		return nil, nil
	}
	locations := index.GetPageLocations()
	result := make([]PageMetadata, 0, len(locations))
	var previousFirstRow int64
	var previousEnd int64
	for i, location := range locations {
		if location == nil {
			return nil, fmt.Errorf("Parquet OffsetIndex page %d is missing", i)
		}
		firstRow := location.GetFirstRowIndex()
		offset := location.GetOffset()
		size := int64(location.GetCompressedPageSize())
		if firstRow < 0 || offset < 0 || size <= 0 || offset > math.MaxInt64-size {
			return nil, fmt.Errorf("Parquet OffsetIndex page %d has invalid location row=%d offset=%d size=%d", i, firstRow, offset, size)
		}
		if i > 0 && (firstRow <= previousFirstRow || offset < previousEnd) {
			return nil, fmt.Errorf("Parquet OffsetIndex page %d is non-monotonic", i)
		}
		previousFirstRow, previousEnd = firstRow, offset+size
		result = append(result, PageMetadata{PageOrdinal: i, FirstRow: firstRow, CompressedOffset: offset, CompressedSize: size})
	}
	return result, nil
}

func decodeDictionaryValues(data []byte, count int, physicalType parquetformat.Type) ([]any, error) {
	return decodeDictionaryValuesWithTypeLength(data, count, physicalType, -1)
}

func decodeDictionaryValuesWithTypeLength(data []byte, count int, physicalType parquetformat.Type, typeLength int) ([]any, error) {
	if count < 0 {
		return nil, fmt.Errorf("negative dictionary value count %d", count)
	}
	values := make([]any, 0, count)
	offset := 0
	read := func(size int) ([]byte, error) {
		if size < 0 || offset > len(data)-size {
			return nil, fmt.Errorf("dictionary page is truncated")
		}
		chunk := data[offset : offset+size]
		offset += size
		return chunk, nil
	}
	for i := 0; i < count; i++ {
		switch physicalType {
		case parquetformat.Types.Boolean:
			byteIndex := i / 8
			if byteIndex >= len(data) {
				return nil, fmt.Errorf("dictionary page is truncated")
			}
			values = append(values, data[byteIndex]&(1<<uint(i%8)) != 0)
		case parquetformat.Types.Int32:
			chunk, err := read(4)
			if err != nil {
				return nil, err
			}
			values = append(values, int64(int32(binary.LittleEndian.Uint32(chunk))))
		case parquetformat.Types.Int64:
			chunk, err := read(8)
			if err != nil {
				return nil, err
			}
			values = append(values, int64(binary.LittleEndian.Uint64(chunk)))
		case parquetformat.Types.Float:
			chunk, err := read(4)
			if err != nil {
				return nil, err
			}
			values = append(values, float64(math.Float32frombits(binary.LittleEndian.Uint32(chunk))))
		case parquetformat.Types.Double:
			chunk, err := read(8)
			if err != nil {
				return nil, err
			}
			values = append(values, math.Float64frombits(binary.LittleEndian.Uint64(chunk)))
		case parquetformat.Types.ByteArray:
			lengthBytes, err := read(4)
			if err != nil {
				return nil, err
			}
			length := int(int32(binary.LittleEndian.Uint32(lengthBytes)))
			chunk, err := read(length)
			if err != nil {
				return nil, err
			}
			values = append(values, append([]byte(nil), chunk...))
		case parquetformat.Types.FixedLenByteArray:
			if typeLength <= 0 {
				return nil, fmt.Errorf("fixed-length dictionary type has invalid width %d", typeLength)
			}
			chunk, err := read(typeLength)
			if err != nil {
				return nil, err
			}
			values = append(values, append([]byte(nil), chunk...))
		default:
			return nil, fmt.Errorf("unsupported dictionary physical type %s", physicalType)
		}
	}
	return values, nil
}

func decodePlainValue(data []byte, physicalType parquetformat.Type) (any, bool) {
	switch physicalType {
	case parquetformat.Types.Boolean:
		if len(data) < 1 {
			return nil, false
		}
		return data[0] != 0, true
	case parquetformat.Types.Int32:
		if len(data) != 4 {
			return nil, false
		}
		return int64(int32(binary.LittleEndian.Uint32(data))), true
	case parquetformat.Types.Int64:
		if len(data) != 8 {
			return nil, false
		}
		return int64(binary.LittleEndian.Uint64(data)), true
	case parquetformat.Types.Float:
		if len(data) != 4 {
			return nil, false
		}
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(data))), true
	case parquetformat.Types.Double:
		if len(data) != 8 {
			return nil, false
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(data)), true
	case parquetformat.Types.ByteArray, parquetformat.Types.FixedLenByteArray:
		return append([]byte(nil), data...), true
	default:
		return nil, false
	}
}

func toInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

func toFloat64(value any) (float64, bool) {
	switch v := value.(type) {
	case float32:
		return float64(v), true
	case float64:
		return v, true
	default:
		return 0, false
	}
}
