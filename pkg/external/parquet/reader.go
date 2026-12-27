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
	"math"
	"reflect"
	"sort"
	"sync"
	"time"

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
	HasMinMax  bool
	Min        any
	Max        any
	NullCount  int64
	HasNulls   bool
	Dictionary []any
	Bloom      BloomFilter
	Pages      []PageMetadata
}

// PageMetadata contains optional page-index bounds. A page with no bounds is
// uncertain and therefore keeps its row group eligible for reading.
type PageMetadata struct {
	HasMinMax bool
	Min       any
	Max       any
	NullOnly  bool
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
		if column.HasMinMax {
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
	Projection         []int
	Filter             func([]types.Datum) (bool, error)
	Limit              int64
	RowGroupPredicates []MetadataPredicate
	MetadataWorkers    int
	MetadataThreshold  int
	PreserveColumnar   bool
	// CollectionColumn is the projected column index used by an integer
	// collection predicate. CollectionKeys is bounded by the external
	// capability negotiation layer and is applied before rows leave the
	// connector.
	CollectionColumn int
	CollectionKeys   map[int64]struct{}
}

type Reader struct {
	store              ObjectStore
	files              []string
	projection         []int
	decoder            Decoder
	retries            int
	batches            []external.ExternalBatch
	idx                int
	opened             bool
	metrics            external.ScanMetrics
	filter             func([]types.Datum) (bool, error)
	limit              int64
	rowGroupPredicates []MetadataPredicate
	metadataWorkers    int
	metadataThreshold  int
	preserveColumnar   bool
	collectionColumn   int
	collectionKeys     map[int64]struct{}
	delivered          int64
	fileIdx            int
	mu                 sync.Mutex
}

func NewReader(store ObjectStore, files []string, projection []int, decoder Decoder, retries int) *Reader {
	return NewReaderWithPushdown(store, files, PushdownOptions{Projection: projection}, decoder, retries)
}

// NewReaderWithPushdown applies connector-approved projection/filter/limit
// operations at the Parquet batch seam. The filter callback is deliberately
// connector-owned; TiDB residual evaluation remains separate and authoritative.
func NewReaderWithPushdown(store ObjectStore, files []string, options PushdownOptions, decoder Decoder, retries int) *Reader {
	filter := options.Filter
	collectionKeys := options.CollectionKeys
	if filter == nil && len(options.CollectionKeys) > 0 {
		keys := make(map[int64]struct{}, len(options.CollectionKeys))
		for key := range options.CollectionKeys {
			keys[key] = struct{}{}
		}
		column := options.CollectionColumn
		filter = func(row []types.Datum) (bool, error) {
			if column < 0 || column >= len(row) {
				return false, nil
			}
			value := row[column]
			switch value.Kind() {
			case types.KindInt64:
				_, ok := keys[value.GetInt64()]
				return ok, nil
			case types.KindUint64:
				v := value.GetUint64()
				if v > uint64(^uint64(0)>>1) {
					return false, nil
				}
				_, ok := keys[int64(v)]
				return ok, nil
			default:
				return false, nil
			}
		}
	}
	return &Reader{store: store, files: append([]string(nil), files...), projection: append([]int(nil), options.Projection...), decoder: decoder, retries: retries, filter: filter, limit: options.Limit, rowGroupPredicates: append([]MetadataPredicate(nil), options.RowGroupPredicates...), metadataWorkers: options.MetadataWorkers, metadataThreshold: options.MetadataThreshold, preserveColumnar: options.PreserveColumnar, collectionColumn: options.CollectionColumn, collectionKeys: collectionKeys}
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
	r.metrics = external.ScanMetrics{SelectedFiles: int64(len(r.files)), Fallbacks: make(map[string]int64)}
	if len(r.rowGroupPredicates) > 0 {
		r.metrics.PushedDown = "row_group_predicate"
	}
	if len(r.collectionKeys) > 0 {
		if r.metrics.PushedDown == "" {
			r.metrics.PushedDown = "join_key_collection"
		} else {
			r.metrics.PushedDown += ",join_key_collection"
		}
	}
	r.opened = true
	return nil
}

// ScanDiagnostic exposes the reader-local metadata pruning and range-read
// counters to the bounded split controller.  The controller aggregates these
// redacted facts across split readers; no object paths or credentials are
// included here.
func (r *Reader) ScanDiagnostic() externalscan.ScanDiagnostic {
	r.mu.Lock()
	metrics := r.metrics
	r.mu.Unlock()
	return externalscan.ScanDiagnostic{
		SelectedRowGroups:          metrics.SelectedRowGroups,
		PrunedRowGroups:            metrics.PrunedRowGroups,
		RetainedUncertainRowGroups: metrics.RetainedUncertainRowGroups,
		RemoteRequests:             metrics.RemoteRequests,
		RemoteBytes:                metrics.RemoteBytes,
		Prefetches:                 metrics.Prefetches,
		CacheHits:                  metrics.CacheHits,
		CacheMisses:                metrics.CacheMisses,
		CacheEvictions:             metrics.CacheEvictions,
		MetadataWorkers:            metrics.MetadataWorkers,
		MetadataThreshold:          metrics.MetadataThreshold,
		Rows:                       metrics.Rows,
		Bytes:                      metrics.Bytes,
	}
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
		rowGroups := []int(nil)
		if len(r.rowGroupPredicates) > 0 {
			groups, inspectErr := InspectRowGroups(ctx, footer)
			if inspectErr != nil {
				// Metadata is an optimization. If it cannot be decoded, retain
				// all row groups and make the fallback visible to diagnostics.
				r.metrics.Fallbacks["row_group_metadata_unavailable"]++
			} else {
				var decisions []RowGroupDecision
				pruneStarted := time.Now()
				if r.metadataWorkers > 1 && r.metadataThreshold > 0 && len(groups) >= r.metadataThreshold {
					workers := r.metadataWorkers
					if workers > len(groups) {
						workers = len(groups)
					}
					r.metrics.MetadataWorkers = int64(workers)
					r.metrics.MetadataThreshold = int64(r.metadataThreshold)
				}
				budget, _ := externalscan.BudgetFromContext(ctx)
				rowGroups, decisions, err = PruneRowGroupsBounded(ctx, groups, r.rowGroupPredicates, MetadataPruneOptions{Workers: r.metadataWorkers, Threshold: r.metadataThreshold, Budget: budget})
				external.RecordScanPhase(ctx, external.ScanPhaseRowGroupPrune, time.Since(pruneStarted))
				if err != nil {
					return external.ExternalBatch{}, err
				}
				for _, decision := range decisions {
					switch decision.Decision {
					case rowGroupPruned:
						r.metrics.PrunedRowGroups++
					case rowGroupRetainedUncertain:
						r.metrics.RetainedUncertainRowGroups++
					default:
						r.metrics.SelectedRowGroups++
					}
				}
				if len(rowGroups) == 0 {
					// Empty pruning is a successful zero-read result. Continue to
					// the next file rather than invoking the decoder.
					r.metrics.PrunedFiles++
					r.batches = nil
					r.idx = 0
					continue
				}
			}
		}
		started = time.Now()
		var batches []external.ExternalBatch
		if rowGroups != nil {
			if r.limit > 0 && r.filter == nil {
				if limitedDecoder, ok := r.decoder.(RowGroupLimitDecoder); ok {
					batches, err = limitedDecoder.DecodeRowGroupsWithLimit(ctx, key, footer, r.projection, rowGroups, r.limit)
				} else if rowGroupDecoder, ok := r.decoder.(RowGroupDecoder); ok {
					batches, err = rowGroupDecoder.DecodeRowGroups(ctx, key, footer, r.projection, rowGroups)
				} else {
					r.metrics.Fallbacks["row_group_decoder_unsupported"]++
					batches, err = r.decoder.Decode(ctx, key, footer, r.projection)
				}
			} else if rowGroupDecoder, ok := r.decoder.(RowGroupDecoder); ok {
				batches, err = rowGroupDecoder.DecodeRowGroups(ctx, key, footer, r.projection, rowGroups)
			} else {
				r.metrics.Fallbacks["row_group_decoder_unsupported"]++
				batches, err = r.decoder.Decode(ctx, key, footer, r.projection)
			}
		} else if r.limit > 0 && r.filter == nil {
			if limitedDecoder, ok := r.decoder.(LimitDecoder); ok {
				batches, err = limitedDecoder.DecodeWithLimit(ctx, key, footer, r.projection, r.limit)
			} else {
				batches, err = r.decoder.Decode(ctx, key, footer, r.projection)
			}
		} else {
			batches, err = r.decoder.Decode(ctx, key, footer, r.projection)
		}
		external.RecordScanPhase(ctx, external.ScanPhaseDecode, time.Since(started))
		if err != nil {
			return external.ExternalBatch{}, err
		}
		if provider, ok := r.decoder.(external.ScanMetricsProvider); ok {
			readMetrics := provider.ScanMetrics()
			r.metrics.RemoteRequests += readMetrics.RemoteRequests
			r.metrics.RemoteBytes += readMetrics.RemoteBytes
			r.metrics.Prefetches += readMetrics.Prefetches
			r.metrics.CacheHits += readMetrics.CacheHits
			r.metrics.CacheMisses += readMetrics.CacheMisses
			r.metrics.CacheEvictions += readMetrics.CacheEvictions
		}
		// Row-oriented executor consumers remain compatible with an optional
		// columnar decoder payload. Materialization happens once at this seam;
		// direct columnar consumers can consume the decoder result before it
		// reaches this reader.
		if !r.preserveColumnar || r.filter != nil || r.limit > 0 {
			for index := range batches {
				if _, materializeErr := batches[index].MaterializeRows(); materializeErr != nil {
					return external.ExternalBatch{}, materializeErr
				}
			}
		}
		// A plain scan has no row-level work to do in this reader.  Return the
		// decoder batches directly instead of allocating a second batch/row
		// slice and copying every datum.  Projection is owned by the decoder,
		// while row-group pruning (when requested) has already happened above.
		// This keeps the pushdown seam from regressing the common full-scan
		// path merely because the reader was constructed with P3 options.
		if r.filter == nil && r.limit <= 0 {
			r.batches = batches
			r.idx = 0
			r.metrics.ReadFiles++
			for _, batch := range batches {
				rows := int64(len(batch.Rows))
				if batch.Columnar != nil {
					rows = int64(batch.Columnar.RowCount)
				}
				r.metrics.Rows += rows
				if batch.Bytes > 0 {
					r.metrics.Bytes += batch.Bytes
					continue
				}
				for _, row := range batch.Rows {
					for _, datum := range row {
						r.metrics.Bytes += datum.EstimatedMemUsage()
					}
				}
			}
			continue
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
			if r.limit > 0 && acceptedRows >= r.limit {
				limitReached = true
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
	metrics := r.metrics
	metrics.Fallbacks = make(map[string]int64, len(r.metrics.Fallbacks))
	for key, value := range r.metrics.Fallbacks {
		metrics.Fallbacks[key] = value
	}
	return metrics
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
