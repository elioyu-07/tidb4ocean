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
	"math"
	"math/big"
	"reflect"
	"sort"

	parquetformat "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
)

var (
	ErrInvalidFooter = fmt.Errorf("invalid Parquet footer: %w", externalscan.ErrMetadataCorrupt)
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

// PredicateOperation is the small, connector-neutral comparison vocabulary
// used by metadata pruning.  A predicate is only allowed to exclude a unit
// when the metadata proves that no row can satisfy it; otherwise the unit is
// retained and the normal residual evaluator remains authoritative.
type PredicateOperation string

const (
	PredicateEqual        PredicateOperation = "equal"
	PredicateNotEqual     PredicateOperation = "not_equal"
	PredicateLess         PredicateOperation = "less"
	PredicateLessEqual    PredicateOperation = "less_equal"
	PredicateGreater      PredicateOperation = "greater"
	PredicateGreaterEqual PredicateOperation = "greater_equal"
	PredicateIsNull       PredicateOperation = "is_null"
	PredicateIsNotNull    PredicateOperation = "is_not_null"
	PredicateIn           PredicateOperation = "in"
	// PredicateRange is an OR of inclusive intervals. It is used for adaptive
	// dynamic domains so multiple compacted ranges remain one bounded metadata
	// predicate rather than accidentally becoming an unsafe conjunction.
	PredicateRange PredicateOperation = "range"
)

// MetadataPredicate is a single conjunct that can be checked against a
// Parquet row-group's statistics. Column is the physical column ordinal.
type MetadataPredicate struct {
	Column    int
	Operation PredicateOperation
	Value     any
}

// RowGroupColumnMetadata is a normalized, diagnostics-safe view of one
// column chunk. Values are decoded into Go scalars where possible. Missing or
// malformed metadata is represented by HasMinMax=false and is never treated
// as proof for exclusion.
type RowGroupColumnMetadata struct {
	HasMinMax bool
	Min       any
	Max       any
	NullCount int64
	HasNulls  bool
	// PhysicalType is retained when metadata was loaded from a real Parquet
	// column chunk. It lets optional dictionary/Bloom/page-index values use the
	// same physical encoding as the predicate without widening generic seams.
	PhysicalType parquetformat.Type
	Dictionary   []any
	Bloom        BloomFilter
	Pages        []PageMetadata
}

// BloomFilter is deliberately tiny so connectors/tests can provide a
// validated implementation without exposing Parquet internals.
type BloomFilter interface {
	MayContain(any) bool
}

// RowGroupMetadata is the normalized metadata used by PruneRowGroups.
type RowGroupMetadata struct {
	Index   int
	NumRows int64
	Columns map[int]RowGroupColumnMetadata
}

// RowGroupDecision records why a row group was selected, pruned, or retained
// as uncertain. It is safe to publish in diagnostics and contains no paths or
// source credentials.
type RowGroupDecision struct {
	RowGroup int
	Decision string
	Source   string
	Reason   string
}

// RowGroupDecoder is an optional extension of Decoder. A decoder that
// implements it can avoid opening data pages for row groups proven irrelevant.
// Decoders that do not implement it receive all rows; pruning remains a safe
// metadata/diagnostic hint rather than a correctness risk.
type RowGroupDecoder interface {
	DecodeRowGroups(context.Context, string, Footer, []int, []int) ([]external.ExternalBatch, error)
}

// PageRangeDecoder is an optional extension for simple flat Parquet schemas.
// Implementations must preserve row order and return an error when a page
// selection cannot be applied safely; Reader then falls back to row groups.
type PageRangeDecoder interface {
	DecodePageRanges(context.Context, string, Footer, []int, []PageReadRange) ([]external.ExternalBatch, error)
}

// LimitDecoder is an optional decoder extension for scans that have no
// residual filter. It allows the decoder to stop reading data pages once the
// requested number of rows has been produced instead of decoding the whole
// object and truncating only in Reader.
type LimitDecoder interface {
	DecodeWithLimit(context.Context, string, Footer, []int, int64) ([]external.ExternalBatch, error)
}

// RowGroupLimitDecoder combines row-group pruning with decoder-side LIMIT.
type RowGroupLimitDecoder interface {
	DecodeRowGroupsWithLimit(context.Context, string, Footer, []int, []int, int64) ([]external.ExternalBatch, error)
}

const (
	RowGroupSelected          = "selected"
	RowGroupPruned            = "pruned"
	RowGroupRetainedUncertain = "retained_uncertain"
	rowGroupSelected          = RowGroupSelected
	rowGroupPruned            = RowGroupPruned
	rowGroupRetainedUncertain = RowGroupRetainedUncertain
)

// PruneRowGroups evaluates all predicates as a conjunction. It returns the
// row-group ordinals that may contain matches and one decision for every input
// group. Missing statistics, unknown types, and unavailable optional indexes
// are always retained_uncertain.
func PruneRowGroups(groups []RowGroupMetadata, predicates []MetadataPredicate) ([]int, []RowGroupDecision) {
	selected := make([]int, 0, len(groups))
	decisions := make([]RowGroupDecision, 0, len(groups))
	for _, group := range groups {
		decision := RowGroupDecision{RowGroup: group.Index, Decision: rowGroupSelected, Source: "row_group", Reason: "metadata may match"}
		for _, predicate := range predicates {
			outcome, source, reason := evaluateMetadataPredicate(group, predicate)
			if outcome == rowGroupPruned {
				decision.Decision, decision.Source, decision.Reason = outcome, source, reason
				break
			}
			if outcome == rowGroupRetainedUncertain && decision.Decision == rowGroupSelected {
				decision.Decision, decision.Source, decision.Reason = outcome, source, reason
			}
		}
		if decision.Decision != rowGroupPruned {
			selected = append(selected, group.Index)
		}
		decisions = append(decisions, decision)
	}
	sort.Ints(selected)
	return selected, decisions
}

func evaluateMetadataPredicate(group RowGroupMetadata, predicate MetadataPredicate) (string, string, string) {
	column, ok := group.Columns[predicate.Column]
	if !ok {
		return rowGroupRetainedUncertain, "row_group", "column metadata unavailable"
	}
	if predicate.Operation == PredicateIsNull {
		if column.HasNulls && column.NullCount == 0 {
			return rowGroupPruned, "minmax", "column has no NULL values"
		}
		return rowGroupRetainedUncertain, "minmax", "NULL count unavailable"
	}
	if predicate.Operation == PredicateIsNotNull {
		if column.HasNulls && column.NullCount >= group.NumRows {
			return rowGroupPruned, "minmax", "column contains only NULL values"
		}
		return rowGroupRetainedUncertain, "minmax", "NULL count unavailable"
	}
	if predicate.Operation == PredicateIn {
		values, ok := predicate.Value.([]int64)
		if !ok || len(values) == 0 {
			return rowGroupRetainedUncertain, "minmax", "collection values unavailable"
		}
		if len(column.Dictionary) > 0 {
			found := false
			for _, candidate := range values {
				for _, dictionaryValue := range column.Dictionary {
					if compareMetadataValues(candidate, dictionaryValue) == 0 {
						found = true
						break
					}
				}
				if found {
					break
				}
			}
			if !found {
				return rowGroupPruned, "dictionary", "dictionary excludes collection values"
			}
		}
		if column.Bloom != nil {
			mayContain := false
			for _, candidate := range values {
				if column.Bloom.MayContain(candidate) {
					mayContain = true
					break
				}
			}
			if !mayContain {
				return rowGroupPruned, "bloom", "Bloom filter excludes collection values"
			}
		}
		if column.HasMinMax {
			boundsOrder := compareMetadataValues(column.Min, column.Max)
			if boundsOrder == minCmpUnknown || boundsOrder > 0 {
				return rowGroupRetainedUncertain, "minmax", "statistics bounds are malformed"
			}
			for _, candidate := range values {
				minCmp := compareMetadataValues(candidate, column.Min)
				maxCmp := compareMetadataValues(candidate, column.Max)
				if minCmp != minCmpUnknown && maxCmp != minCmpUnknown && minCmp >= 0 && maxCmp <= 0 {
					return rowGroupSelected, "minmax", "collection value may match"
				}
			}
			return rowGroupPruned, "minmax", "row-group bounds exclude collection values"
		}
		return rowGroupRetainedUncertain, "row_group", "collection statistics unavailable"
	}
	if predicate.Operation == PredicateRange {
		ranges, ok := predicate.Value.([]external.DynamicFilterInterval)
		if !ok || len(ranges) == 0 {
			return rowGroupRetainedUncertain, "minmax", "range values unavailable"
		}
		if !column.HasMinMax {
			return rowGroupRetainedUncertain, "row_group", "range statistics unavailable"
		}
		if boundsOrder := compareMetadataValues(column.Min, column.Max); boundsOrder == minCmpUnknown || boundsOrder > 0 {
			return rowGroupRetainedUncertain, "minmax", "statistics bounds are malformed"
		}
		for _, candidate := range ranges {
			if candidate.Min > candidate.Max {
				return rowGroupRetainedUncertain, "minmax", "range bounds malformed"
			}
			minCmp := compareMetadataValues(column.Max, candidate.Min)
			maxCmp := compareMetadataValues(column.Min, candidate.Max)
			if minCmp == minCmpUnknown || maxCmp == minCmpUnknown {
				return rowGroupRetainedUncertain, "minmax", "range statistics type is incompatible"
			}
			if minCmp >= 0 && maxCmp <= 0 {
				return rowGroupSelected, "minmax", "range may match row-group bounds"
			}
		}
		return rowGroupPruned, "minmax", "row-group bounds exclude ranges"
	}
	// Equality can use dictionary and Bloom proofs before min/max. Both are
	// negative-only proofs: a positive result never excludes a row group.
	if predicate.Operation == PredicateEqual {
		if len(column.Dictionary) > 0 {
			found := false
			for _, value := range column.Dictionary {
				if compareMetadataValues(value, predicate.Value) == 0 {
					found = true
					break
				}
			}
			if !found {
				return rowGroupPruned, "dictionary", "dictionary does not contain equality value"
			}
		}
		if column.Bloom != nil && !column.Bloom.MayContain(predicate.Value) {
			return rowGroupPruned, "bloom", "Bloom filter excludes equality value"
		}
	}
	if column.HasMinMax {
		boundsOrder := compareMetadataValues(column.Min, column.Max)
		if boundsOrder == minCmpUnknown || boundsOrder > 0 {
			return rowGroupRetainedUncertain, "minmax", "statistics bounds are malformed"
		}
		minCmp := compareMetadataValues(predicate.Value, column.Min)
		maxCmp := compareMetadataValues(predicate.Value, column.Max)
		if minCmp == minCmpUnknown || maxCmp == minCmpUnknown {
			return rowGroupRetainedUncertain, "minmax", "statistics type is incompatible"
		}
		switch predicate.Operation {
		case PredicateEqual:
			if minCmp < 0 || maxCmp > 0 {
				return rowGroupPruned, "minmax", "equality value is outside row-group bounds"
			}
		case PredicateLess:
			if compareMetadataValues(column.Min, predicate.Value) >= 0 {
				return rowGroupPruned, "minmax", "row-group minimum is not less than predicate"
			}
		case PredicateLessEqual:
			if compareMetadataValues(column.Min, predicate.Value) > 0 {
				return rowGroupPruned, "minmax", "row-group minimum is greater than predicate"
			}
		case PredicateGreater:
			if compareMetadataValues(column.Max, predicate.Value) <= 0 {
				return rowGroupPruned, "minmax", "row-group maximum is not greater than predicate"
			}
		case PredicateGreaterEqual:
			if compareMetadataValues(column.Max, predicate.Value) < 0 {
				return rowGroupPruned, "minmax", "row-group maximum is below predicate"
			}
		case PredicateNotEqual:
			// A not-equal predicate can only be proven impossible when the
			// bounds collapse to the single compared value and there are no
			// NULLs (SQL NULL semantics otherwise retain uncertainty).
			if minCmp == 0 && maxCmp == 0 && (!column.HasNulls || column.NullCount == 0) {
				return rowGroupPruned, "minmax", "all values equal excluded value"
			}
		}
		return rowGroupSelected, "minmax", "bounds may match"
	}
	for _, page := range column.Pages {
		if !page.HasMinMax && !page.NullOnly {
			return rowGroupRetainedUncertain, "page_index", "page index is incomplete"
		}
		if page.NullOnly {
			continue
		}
		if page.HasMinMax && pageMayMatch(page, predicate) {
			return rowGroupSelected, "page_index", "page index may match"
		}
	}
	if len(column.Pages) > 0 {
		return rowGroupPruned, "page_index", "page index excludes predicate"
	}
	return rowGroupRetainedUncertain, "row_group", "statistics unavailable; retain row group"
}

func pageMayMatch(page PageMetadata, predicate MetadataPredicate) bool {
	if !page.HasMinMax {
		return true
	}
	min := compareMetadataValues(predicate.Value, page.Min)
	max := compareMetadataValues(predicate.Value, page.Max)
	if min == minCmpUnknown || max == minCmpUnknown {
		return true
	}
	switch predicate.Operation {
	case PredicateEqual:
		return min >= 0 && max <= 0
	case PredicateLess:
		return compareMetadataValues(page.Min, predicate.Value) < 0
	case PredicateLessEqual:
		return compareMetadataValues(page.Min, predicate.Value) <= 0
	case PredicateGreater:
		return compareMetadataValues(page.Max, predicate.Value) > 0
	case PredicateGreaterEqual:
		return compareMetadataValues(page.Max, predicate.Value) >= 0
	case PredicateNotEqual:
		return compareMetadataValues(page.Min, page.Max) != 0 || min != 0
	case PredicateIn:
		values, ok := predicate.Value.([]int64)
		if !ok {
			return true
		}
		for _, value := range values {
			candidateMin := compareMetadataValues(value, page.Min)
			candidateMax := compareMetadataValues(value, page.Max)
			if candidateMin != minCmpUnknown && candidateMax != minCmpUnknown && candidateMin >= 0 && candidateMax <= 0 {
				return true
			}
		}
		return false
	case PredicateRange:
		ranges, ok := predicate.Value.([]external.DynamicFilterInterval)
		if !ok {
			return true
		}
		for _, candidate := range ranges {
			upper := compareMetadataValues(page.Max, candidate.Min)
			lower := compareMetadataValues(page.Min, candidate.Max)
			if upper != minCmpUnknown && lower != minCmpUnknown && upper >= 0 && lower <= 0 {
				return true
			}
		}
		return false
	default:
		return true
	}
}

const minCmpUnknown = math.MinInt

// compareMetadataValues returns -1/0/1. It intentionally accepts the scalar
// types emitted by Arrow and Iceberg metadata; unsupported values return a
// sentinel and therefore force safe retention.
func compareMetadataValues(left, right any) int {
	if left == nil || right == nil {
		return minCmpUnknown
	}
	if l, lok := integerMetadataValue(left); lok {
		if r, rok := integerMetadataValue(right); rok {
			return l.Cmp(r)
		}
	}
	if l, ok := numericMetadataValue(left); ok {
		if r, ok := numericMetadataValue(right); ok {
			if l < r {
				return -1
			}
			if l > r {
				return 1
			}
			return 0
		}
	}
	switch l := left.(type) {
	case string:
		r, ok := right.(string)
		if !ok {
			return minCmpUnknown
		}
		if l < r {
			return -1
		}
		if l > r {
			return 1
		}
		return 0
	case []byte:
		r, ok := right.([]byte)
		if !ok {
			return minCmpUnknown
		}
		return bytesCompare(l, r)
	default:
		if reflect.DeepEqual(left, right) {
			return 0
		}
		return minCmpUnknown
	}
}

func integerMetadataValue(value any) (*big.Int, bool) {
	result := new(big.Int)
	switch value := value.(type) {
	case int:
		return result.SetInt64(int64(value)), true
	case int8:
		return result.SetInt64(int64(value)), true
	case int16:
		return result.SetInt64(int64(value)), true
	case int32:
		return result.SetInt64(int64(value)), true
	case int64:
		return result.SetInt64(value), true
	case uint:
		return result.SetUint64(uint64(value)), true
	case uint8:
		return result.SetUint64(uint64(value)), true
	case uint16:
		return result.SetUint64(uint64(value)), true
	case uint32:
		return result.SetUint64(uint64(value)), true
	case uint64:
		return result.SetUint64(value), true
	default:
		return nil, false
	}
}

func numericMetadataValue(value any) (float64, bool) {
	switch value := value.(type) {
	case int:
		return float64(value), true
	case int8:
		return float64(value), true
	case int16:
		return float64(value), true
	case int32:
		return float64(value), true
	case int64:
		return float64(value), true
	case uint:
		return float64(value), true
	case uint8:
		return float64(value), true
	case uint16:
		return float64(value), true
	case uint32:
		return float64(value), true
	case uint64:
		return float64(value), true
	case float32:
		return float64(value), true
	case float64:
		return value, true
	default:
		return 0, false
	}
}

func bytesCompare(left, right []byte) int {
	for i := 0; i < len(left) && i < len(right); i++ {
		if left[i] < right[i] {
			return -1
		}
		if left[i] > right[i] {
			return 1
		}
	}
	if len(left) < len(right) {
		return -1
	}
	if len(left) > len(right) {
		return 1
	}
	return 0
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

// InspectRowGroups decodes only the footer metadata and returns normalized
// row-group statistics. It performs no data-page reads. A malformed footer is
// returned as an error so callers can classify it and choose a safe fallback.
func InspectRowGroups(_ context.Context, footer Footer) ([]RowGroupMetadata, error) {
	fileMetadata, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: decode Parquet row-group metadata: %w", externalscan.ErrMetadataCorrupt, err)
	}
	groups := make([]RowGroupMetadata, 0, fileMetadata.NumRowGroups())
	for index := 0; index < fileMetadata.NumRowGroups(); index++ {
		rowGroup := fileMetadata.RowGroup(index)
		group := RowGroupMetadata{Index: index, NumRows: rowGroup.NumRows(), Columns: make(map[int]RowGroupColumnMetadata, rowGroup.NumColumns())}
		for columnIndex := 0; columnIndex < rowGroup.NumColumns(); columnIndex++ {
			chunk, err := rowGroup.ColumnChunk(columnIndex)
			if err != nil {
				return nil, fmt.Errorf("%w: row-group %d column %d metadata: %w", externalscan.ErrMetadataCorrupt, index, columnIndex, err)
			}
			column := RowGroupColumnMetadata{}
			stats, err := chunk.Statistics()
			if err != nil {
				return nil, fmt.Errorf("%w: row-group %d column %d statistics: %w", externalscan.ErrMetadataCorrupt, index, columnIndex, err)
			}
			if stats != nil && stats.HasMinMax() {
				column.Min, column.Max, column.HasMinMax = statisticsBounds(stats)
			}
			if stats != nil && stats.HasNullCount() {
				column.NullCount, column.HasNulls = stats.NullCount(), true
			}
			// Dictionary/Bloom/page-index metadata is optional. We record the
			// presence of an index only when it is explicitly advertised; a
			// positive/unknown index never becomes an exclusion proof here.
			if chunk.BloomFilterLength() > 0 {
				column.Bloom = unavailableBloomFilter{}
			}
			group.Columns[columnIndex] = column
		}
		groups = append(groups, group)
	}
	return groups, nil
}

// InspectRowGroupsFromStore enriches footer row-group statistics with optional
// dictionary, Bloom, ColumnIndex, and OffsetIndex metadata. Optional index
// failures are deliberately ignored: callers retain the base row-group
// metadata and perform a safe complete read rather than returning partial data.
func InspectRowGroupsFromStore(ctx context.Context, store ObjectStore, key string, footer Footer, retries int) ([]RowGroupMetadata, error) {
	groups, err := InspectRowGroups(ctx, footer)
	if err != nil {
		return nil, err
	}
	return EnrichRowGroupsFromStore(ctx, store, key, footer, retries, groups, nil, nil)
}

// EnrichRowGroupsFromStore loads optional Parquet indexes for the requested
// row groups and columns. The footer statistics in groups remain the source
// of truth; optional index failures retain those statistics and never make a
// scan fail. Restricting the load set is important for remote objects because
// dictionary, Bloom, and page-index payloads are separate range reads.
//
// A nil rowGroupIndexes or columns means all row groups or all columns,
// respectively. The function returns a copy of groups so callers can safely
// retain the cheap footer-only view for fallback and diagnostics.
func EnrichRowGroupsFromStore(ctx context.Context, store ObjectStore, key string, footer Footer, retries int, groups []RowGroupMetadata, rowGroupIndexes []int, columns []int) ([]RowGroupMetadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return groups, nil
	}
	if store == nil {
		return nil, fmt.Errorf("Parquet index reader requires an object store")
	}
	enriched := make([]RowGroupMetadata, len(groups))
	for i, group := range groups {
		enriched[i] = group
		enriched[i].Columns = make(map[int]RowGroupColumnMetadata, len(group.Columns))
		for ordinal, column := range group.Columns {
			enriched[i].Columns[ordinal] = column
		}
	}
	selectedGroups := make(map[int]struct{}, len(rowGroupIndexes))
	if len(rowGroupIndexes) > 0 {
		for _, index := range rowGroupIndexes {
			selectedGroups[index] = struct{}{}
		}
	}
	selectedColumns := make(map[int]struct{}, len(columns))
	if len(columns) > 0 {
		for _, column := range columns {
			selectedColumns[column] = struct{}{}
		}
	}
	size := footer.MetadataOffset + int64(len(footer.Metadata)) + 8
	metadataValue, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return enriched, nil
	}
	metadataValue.SetSourceFileSize(size)
	source := &remoteReaderAtSeeker{ctx: ctx, store: store, key: key, size: size, retries: retries}
	reader, err := file.NewParquetReader(source, file.WithMetadata(metadataValue))
	if err != nil {
		return enriched, nil
	}
	defer reader.Close()
	for rowGroup := range enriched {
		if len(selectedGroups) > 0 {
			if _, ok := selectedGroups[enriched[rowGroup].Index]; !ok {
				continue
			}
		}
		for columnOrdinal := range enriched[rowGroup].Columns {
			if len(selectedColumns) > 0 {
				if _, ok := selectedColumns[columnOrdinal]; !ok {
					continue
				}
			}
			indexMetadata, indexErr := loadIndexMetadataFromReader(reader, metadataValue, size, enriched[rowGroup].Index, columnOrdinal)
			if indexErr != nil || !indexMetadata.Validated {
				continue
			}
			column := enriched[rowGroup].Columns[columnOrdinal]
			column.PhysicalType = indexMetadata.PhysicalType
			column.Dictionary = indexMetadata.Dictionary
			column.Bloom = indexMetadata.Bloom
			if len(indexMetadata.ColumnPages) > 0 {
				column.Pages = indexMetadata.ColumnPages
			}
			enriched[rowGroup].Columns[columnOrdinal] = column
		}
	}
	return enriched, nil
}

func statisticsBounds(stats metadata.TypedStatistics) (any, any, bool) {
	if stats == nil || !stats.HasMinMax() {
		return nil, nil, false
	}
	switch value := stats.(type) {
	case *metadata.Int32Statistics:
		return value.Min(), value.Max(), true
	case *metadata.Int64Statistics:
		return value.Min(), value.Max(), true
	case *metadata.Float32Statistics:
		return value.Min(), value.Max(), true
	case *metadata.Float64Statistics:
		return value.Min(), value.Max(), true
	case *metadata.BooleanStatistics:
		return value.Min(), value.Max(), true
	case *metadata.ByteArrayStatistics:
		return []byte(value.Min()), []byte(value.Max()), true
	case *metadata.FixedLenByteArrayStatistics:
		return []byte(value.Min()), []byte(value.Max()), true
	default:
		return nil, nil, false
	}
}

// unavailableBloomFilter intentionally reports uncertainty. Reading and
// validating an actual Bloom payload requires the decoder's range-reader and
// is opt-in through RowGroupColumnMetadata.Bloom; absence never prunes rows.
type unavailableBloomFilter struct{}

func (unavailableBloomFilter) MayContain(any) bool { return true }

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
	// SnapshotID is copied into page-range decisions so a selected byte range
	// cannot be accidentally reused across Iceberg snapshots.
	SnapshotID string
	// SchemaFingerprint binds columnar batches to the schema used by the
	// pinned snapshot. It is optional for legacy callers.
	SchemaFingerprint  string
	Filter             func([]types.Datum) (bool, error)
	Limit              int64
	RowGroupPredicates []MetadataPredicate
	MetadataWorkers    int
	MetadataThreshold  int
	PreserveColumnar   bool
	// ColumnarPredicates are connector-safe predicates evaluated over typed
	// batches before any row materialization. They remain an optimization; the
	// executor's residual conditions remain authoritative.
	ColumnarPredicates []MetadataPredicate
	// FieldIDs are pinned logical field IDs in SchemaColumns order.
	FieldIDs      []int
	FieldRequired []bool
	// CollectionColumn is the projected column index used by an integer
	// collection predicate. CollectionKeys is bounded by the external
	// capability negotiation layer and is applied before rows leave the
	// connector.
	CollectionColumn int
	CollectionKeys   map[int64]struct{}
	// DynamicFilter is an optional adaptive candidate domain.  It is applied
	// as a conservative row predicate in addition to metadata pruning; the
	// exact Join residual remains authoritative in the executor.
	DynamicFilter *external.DynamicFilterDomain
}
