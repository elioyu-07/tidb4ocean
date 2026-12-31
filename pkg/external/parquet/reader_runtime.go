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
	"time"

	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
)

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
	columnarDiagnostic externalscan.ScanDiagnosticExtension
	filter             func([]types.Datum) (bool, error)
	limit              int64
	rowGroupPredicates []MetadataPredicate
	columnarPredicates []MetadataPredicate
	fieldIDs           []int
	fieldRequired      []bool
	metadataWorkers    int
	metadataThreshold  int
	preserveColumnar   bool
	collectionColumn   int
	collectionKeys     map[int64]struct{}
	snapshotID         string
	schemaFingerprint  string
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
	if options.DynamicFilter != nil && options.CollectionColumn >= 0 {
		domain := *options.DynamicFilter
		domainFilter := func(row []types.Datum) (bool, error) {
			if options.CollectionColumn >= len(row) {
				return false, nil
			}
			value, ok := dynamicFilterDatumInt64(row[options.CollectionColumn])
			if !ok {
				return false, nil
			}
			switch domain.Representation {
			case external.DynamicFilterEmpty:
				return false, nil
			case external.DynamicFilterExact:
				for _, candidate := range domain.Values {
					if value == candidate {
						return true, nil
					}
				}
				return false, nil
			case external.DynamicFilterRange:
				for _, candidate := range domain.Ranges {
					if candidate.Min <= value && value <= candidate.Max {
						return true, nil
					}
				}
				return false, nil
			default:
				// Summary/unknown are not negative proofs at this seam.
				return true, nil
			}
		}
		if filter == nil {
			filter = domainFilter
		} else {
			previous := filter
			filter = func(row []types.Datum) (bool, error) {
				keep, err := previous(row)
				if err != nil || !keep {
					return keep, err
				}
				return domainFilter(row)
			}
		}
	}
	rowGroupPredicates := append([]MetadataPredicate(nil), options.RowGroupPredicates...)
	columnarPredicates := append([]MetadataPredicate(nil), options.ColumnarPredicates...)
	return &Reader{store: store, files: append([]string(nil), files...), projection: append([]int(nil), options.Projection...), decoder: decoder, retries: retries, filter: filter, limit: options.Limit, rowGroupPredicates: rowGroupPredicates, metadataWorkers: options.MetadataWorkers, metadataThreshold: options.MetadataThreshold, preserveColumnar: options.PreserveColumnar, columnarPredicates: columnarPredicates, fieldIDs: append([]int(nil), options.FieldIDs...), fieldRequired: append([]bool(nil), options.FieldRequired...), collectionColumn: options.CollectionColumn, collectionKeys: collectionKeys, snapshotID: options.SnapshotID, schemaFingerprint: options.SchemaFingerprint}
}

// remapRowGroupPredicates resolves logical Iceberg schema ordinals to the
// physical Parquet ordinals in one file footer.  Field-ID decoding already
// performs this mapping for projection; pruning must use the same identity or
// it would either inspect the wrong column or, conservatively, skip pruning.
func remapRowGroupPredicates(footer Footer, predicates []MetadataPredicate, fieldIDs []int) ([]MetadataPredicate, error) {
	if len(predicates) == 0 || len(fieldIDs) == 0 {
		return append([]MetadataPredicate(nil), predicates...), nil
	}
	metadataValue, err := metadata.NewFileMetaData(footer.Metadata, nil)
	if err != nil {
		return nil, err
	}
	physicalByID := make(map[int]int, metadataValue.NumColumns())
	for physical := 0; physical < metadataValue.NumColumns(); physical++ {
		id := int(metadataValue.Schema.Column(physical).SchemaNode().FieldID())
		if id <= 0 {
			return nil, fmt.Errorf("Parquet field ID is missing at physical column %d", physical)
		}
		if _, exists := physicalByID[id]; exists {
			return nil, fmt.Errorf("duplicate Parquet field ID %d", id)
		}
		physicalByID[id] = physical
	}
	logicalToPhysical := make([]int, len(fieldIDs))
	for logical, id := range fieldIDs {
		physical, ok := physicalByID[id]
		if !ok {
			return nil, fmt.Errorf("Parquet field ID %d is missing", id)
		}
		logicalToPhysical[logical] = physical
	}
	remapped := make([]MetadataPredicate, len(predicates))
	for index, predicate := range predicates {
		if predicate.Column < 0 || predicate.Column >= len(logicalToPhysical) {
			return nil, fmt.Errorf("logical predicate column %d is outside pinned schema", predicate.Column)
		}
		predicate.Column = logicalToPhysical[predicate.Column]
		remapped[index] = predicate
	}
	return remapped, nil
}

const maxOptionalIndexCandidates = 4

type fieldIDDecoder interface {
	DecodeWithFieldIDs(context.Context, string, Footer, []int, []int, int64, []int) ([]external.ExternalBatch, error)
}
type requiredFieldIDDecoder interface {
	DecodeWithFieldIDsRequired(context.Context, string, Footer, []int, []int, int64, []int, []bool) ([]external.ExternalBatch, error)
}

func (r *Reader) decode(ctx context.Context, key string, footer Footer, projection, rowGroups []int, limit int64) ([]external.ExternalBatch, error) {
	if len(r.fieldIDs) > 0 {
		if decoder, ok := r.decoder.(requiredFieldIDDecoder); ok {
			return decoder.DecodeWithFieldIDsRequired(ctx, key, footer, projection, rowGroups, limit, r.fieldIDs, r.fieldRequired)
		}
		if decoder, ok := r.decoder.(fieldIDDecoder); ok {
			return decoder.DecodeWithFieldIDs(ctx, key, footer, projection, rowGroups, limit, r.fieldIDs)
		}
	}
	if len(rowGroups) > 0 && limit > 0 {
		if decoder, ok := r.decoder.(RowGroupLimitDecoder); ok {
			return decoder.DecodeRowGroupsWithLimit(ctx, key, footer, projection, rowGroups, limit)
		}
	}
	if limit > 0 {
		if decoder, ok := r.decoder.(LimitDecoder); ok {
			return decoder.DecodeWithLimit(ctx, key, footer, projection, limit)
		}
	}
	if len(rowGroups) > 0 {
		if decoder, ok := r.decoder.(RowGroupDecoder); ok {
			return decoder.DecodeRowGroups(ctx, key, footer, projection, rowGroups)
		}
	}
	return r.decoder.Decode(ctx, key, footer, projection)
}

// shouldLoadOptionalIndexes is the cost gate for remote optional metadata.
// Footer statistics have already produced candidates, so loading indexes is
// worthwhile only when the candidate set is bounded or when the footer has
// already excluded at least half of the row groups. This keeps broad scans on
// the cheaper row-group path while preserving dictionary/page-index pruning
// for genuinely selective scans and small fixtures.
func shouldLoadOptionalIndexes(totalGroups, candidateGroups int, predicates []MetadataPredicate) bool {
	if totalGroups <= 0 || candidateGroups <= 0 || len(predicates) == 0 {
		return false
	}
	if candidateGroups <= maxOptionalIndexCandidates {
		return true
	}
	return candidateGroups*2 <= totalGroups
}

func predicateColumns(predicates []MetadataPredicate) []int {
	columns := make([]int, 0, len(predicates))
	seen := make(map[int]struct{}, len(predicates))
	for _, predicate := range predicates {
		if _, ok := seen[predicate.Column]; ok {
			continue
		}
		seen[predicate.Column] = struct{}{}
		columns = append(columns, predicate.Column)
	}
	return columns
}

func dynamicFilterDatumInt64(value types.Datum) (int64, bool) {
	switch value.Kind() {
	case types.KindInt64:
		return value.GetInt64(), true
	case types.KindUint64:
		v := value.GetUint64()
		if v > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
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
	r.columnarDiagnostic = externalscan.ScanDiagnosticExtension{BatchFallbacks: make(map[string]int64), BatchAdmissionReasons: make(map[string]int64), PhaseTimings: make(map[string]time.Duration)}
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
		Columnar:                   r.columnarDiagnostic,
		SelectedRowGroups:          metrics.SelectedRowGroups,
		PrunedRowGroups:            metrics.PrunedRowGroups,
		RetainedUncertainRowGroups: metrics.RetainedUncertainRowGroups,
		SelectedPages:              metrics.SelectedPages,
		PrunedPages:                metrics.PrunedPages,
		RetainedUncertainPages:     metrics.RetainedUncertainPages,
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
		rowGroupPredicates := r.rowGroupPredicates
		if len(rowGroupPredicates) > 0 && len(r.fieldIDs) > 0 {
			mapped, mapErr := remapRowGroupPredicates(footer, rowGroupPredicates, r.fieldIDs)
			if mapErr != nil {
				r.metrics.Fallbacks["row_group_field_id_mapping_unavailable"]++
				rowGroupPredicates = nil
			} else {
				rowGroupPredicates = mapped
			}
		}
		rowGroups := []int(nil)
		var pageRanges []PageReadRange
		if len(rowGroupPredicates) > 0 {
			// Footer min/max/null-count are already present in the tail range we
			// fetched above. Use them as the cheap first pass before opening any
			// optional Dictionary/Bloom/page-index ranges. Loading optional indexes
			// for every row group was the primary source of the observed regression
			// on selective predicates.
			groups, inspectErr := InspectRowGroups(ctx, footer)
			if inspectErr != nil {
				// Metadata is an optimization. If it cannot be decoded, retain
				// all row groups and make the fallback visible to diagnostics.
				r.metrics.Fallbacks["row_group_metadata_unavailable"]++
			} else {
				footerCandidates, _, candidateErr := PruneRowGroupsBounded(ctx, groups, rowGroupPredicates, MetadataPruneOptions{Workers: r.metadataWorkers, Threshold: r.metadataThreshold})
				if candidateErr != nil {
					return external.ExternalBatch{}, candidateErr
				}
				if shouldLoadOptionalIndexes(len(groups), len(footerCandidates), rowGroupPredicates) {
					indexColumns := predicateColumns(rowGroupPredicates)
					enriched, enrichErr := EnrichRowGroupsFromStore(ctx, r.store, key, footer, r.retries, groups, footerCandidates, indexColumns)
					if enrichErr == nil {
						groups = enriched
					} else {
						if ctx.Err() != nil {
							return external.ExternalBatch{}, ctx.Err()
						}
						// Optional metadata is advisory. Keep the footer-only groups and
						// make the skipped enrichment visible without failing the scan.
						r.metrics.Fallbacks["optional_index_unavailable"]++
					}
				} else if len(footerCandidates) > 0 {
					// A broad candidate set is intentionally left on the footer-only
					// path: optional indexes would inspect most of the file without
					// reducing enough data to repay their remote-read cost.
					r.metrics.Fallbacks["optional_index_gate_skipped"]++
				}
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
				rowGroups, decisions, err = PruneRowGroupsBounded(ctx, groups, rowGroupPredicates, MetadataPruneOptions{Workers: r.metadataWorkers, Threshold: r.metadataThreshold, Budget: budget})
				external.RecordScanPhase(ctx, external.ScanPhaseRowGroupPrune, time.Since(pruneStarted))
				if err != nil {
					return external.ExternalBatch{}, err
				}
				for _, decision := range decisions {
					if decision.Source == "dictionary" || decision.Source == "bloom" || decision.Source == "page_index" {
						r.metrics.Fallbacks["index_"+decision.Source+"_"+decision.Decision]++
					}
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
				var selectedPages, prunedPages, uncertainPages int64
				pageRanges, selectedPages, prunedPages, uncertainPages = selectPageRangesForReader(groups, rowGroups, rowGroupPredicates, r.snapshotID)
				r.metrics.SelectedPages += selectedPages
				r.metrics.PrunedPages += prunedPages
				r.metrics.RetainedUncertainPages += uncertainPages
				if len(pageRanges) == 0 && selectedPages == 0 && uncertainPages == 0 && prunedPages > 0 {
					// Every candidate row group was covered by a complete page index
					// proof. Avoid reopening those groups through the row-group fallback.
					// The row-group decision counters above counted them as selected
					// before page-level proof refined the result.
					r.metrics.SelectedRowGroups -= int64(len(rowGroups))
					r.metrics.PrunedRowGroups += int64(len(rowGroups))
					r.metrics.PrunedFiles++
					continue
				}
			}
		}
		started = time.Now()
		var batches []external.ExternalBatch
		if len(pageRanges) > 0 && len(r.fieldIDs) == 0 {
			if pageDecoder, ok := r.decoder.(PageRangeDecoder); ok {
				batches, err = pageDecoder.DecodePageRanges(ctx, key, footer, r.projection, pageRanges)
				if err != nil {
					r.metrics.Fallbacks["page_range_decoder_unsupported"]++
					batches, err = nil, nil
				}
			} else {
				r.metrics.Fallbacks["page_range_decoder_unsupported"]++
			}
			if batches == nil && err == nil {
				batches, err = r.decode(ctx, key, footer, r.projection, rowGroups, 0)
			}
		} else if rowGroups != nil {
			// A decoder-side LIMIT is only safe when no later residual or
			// columnar predicate can discard rows.  Pushing the limit through a
			// row-group-pruned scan with a residual filter would decode the first
			// N candidates, discard them, and return EOF instead of continuing to
			// find N matching rows.
			decodeLimit := int64(0)
			if r.filter == nil && len(r.columnarPredicates) == 0 {
				decodeLimit = r.limit
			}
			batches, err = r.decode(ctx, key, footer, r.projection, rowGroups, decodeLimit)
		} else if r.limit > 0 && r.filter == nil && len(r.columnarPredicates) == 0 {
			batches, err = r.decode(ctx, key, footer, r.projection, nil, r.limit)
		} else {
			batches, err = r.decode(ctx, key, footer, r.projection, rowGroups, 0)
		}
		external.RecordScanPhase(ctx, external.ScanPhaseDecode, time.Since(started))
		if err != nil {
			releaseExternalBatches(batches)
			return external.ExternalBatch{}, err
		}
		if err := r.bindColumnarIdentity(batches); err != nil {
			releaseExternalBatches(batches)
			return external.ExternalBatch{}, err
		}
		if err := r.applyColumnarPredicates(batches); err != nil {
			releaseExternalBatches(batches)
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
					releaseExternalBatches(batches)
					return external.ExternalBatch{}, materializeErr
				}
				// Row filtering/limit handling below no longer needs the
				// columnar backing buffer. Release it while retaining the
				// materialized rows so rejected or unconsumed batches cannot
				// leak their decoder-owned vectors.
				if (r.filter != nil || r.limit > 0) && batches[index].Columnar != nil {
					batches[index].Columnar.Release()
					batches[index].Columnar = nil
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
						releaseExternalBatches(batches)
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
		// `filtered` owns copies of the accepted row slices. Release every
		// decoder batch now that ownership has transferred, including batches
		// skipped after LIMIT or rejected by the residual filter.
		releaseExternalBatches(batches)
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

func releaseExternalBatches(batches []external.ExternalBatch) {
	for index := range batches {
		batches[index].Release()
	}
}

func (r *Reader) applyColumnarPredicates(batches []external.ExternalBatch) error {
	if len(r.columnarPredicates) == 0 {
		return nil
	}
	for index := range batches {
		if batches[index].Columnar == nil {
			continue
		}
		r.columnarDiagnostic.BatchCount++
		r.columnarDiagnostic.TypedVectorDecodeRows += int64(batches[index].Columnar.RowCount)
		r.columnarDiagnostic.TypedVectorDecodeBytes += batches[index].Columnar.Bytes
		if int64(batches[index].Columnar.RowCount) > r.columnarDiagnostic.MaxBatchRows {
			r.columnarDiagnostic.MaxBatchRows = int64(batches[index].Columnar.RowCount)
		}
		r.columnarDiagnostic.SelectedColumns = predicateColumns(r.columnarPredicates)
		r.columnarDiagnostic.MaterializedColumns = append([]int(nil), batches[index].Columnar.Projection...)
		selection, err := FilterColumnarBatch(batches[index].Columnar, r.columnarPredicates, fmt.Sprintf("%s:%d", r.snapshotID, index))
		if err != nil {
			r.metrics.Fallbacks["columnar_filter_unsupported"]++
			r.columnarDiagnostic.BatchFallbacks["columnar_filter_unsupported"]++
			continue
		}
		r.columnarDiagnostic.LateMaterializationRows += int64(len(selection.Positions))
		if batches[index].Columnar.RowCount > 0 {
			r.columnarDiagnostic.SelectionDensity = float64(len(selection.Positions)) / float64(batches[index].Columnar.RowCount)
		}
		selected, err := batches[index].Columnar.SelectRows(selection.Positions)
		if err != nil {
			return err
		}
		batches[index].Columnar.Release()
		batches[index].Columnar = selected
		batches[index].Bytes = selected.Bytes
	}
	return nil
}

func (r *Reader) bindColumnarIdentity(batches []external.ExternalBatch) error {
	for index := range batches {
		batch := batches[index].Columnar
		if batch == nil {
			continue
		}
		if r.snapshotID != "" && batch.SnapshotID != "" && batch.SnapshotID != r.snapshotID {
			return fmt.Errorf("columnar batch snapshot %q does not match pinned snapshot %q", batch.SnapshotID, r.snapshotID)
		}
		if r.schemaFingerprint != "" && batch.SchemaFingerprint != "" && batch.SchemaFingerprint != r.schemaFingerprint {
			return fmt.Errorf("columnar batch schema %q does not match pinned schema %q", batch.SchemaFingerprint, r.schemaFingerprint)
		}
		if batch.SnapshotID == "" {
			batch.SnapshotID = r.snapshotID
		}
		if batch.SchemaFingerprint == "" {
			batch.SchemaFingerprint = r.schemaFingerprint
		}
		if batches[index].SnapshotID == "" {
			batches[index].SnapshotID = batch.SnapshotID
		}
	}
	return nil
}

func selectPageRangesForReader(groups []RowGroupMetadata, rowGroups []int, predicates []MetadataPredicate, snapshotID string) ([]PageReadRange, int64, int64, int64) {
	columns := make(map[int]struct{})
	for _, predicate := range predicates {
		columns[predicate.Column] = struct{}{}
	}
	if len(columns) != 1 {
		return nil, 0, 0, 0
	}
	selected := make(map[int]struct{}, len(rowGroups))
	for _, rowGroup := range rowGroups {
		selected[rowGroup] = struct{}{}
	}
	var ranges []PageReadRange
	var selectedPages, prunedPages, uncertainPages int64
	for _, group := range groups {
		if _, ok := selected[group.Index]; !ok {
			continue
		}
		groupRanges, decisions, err := SelectPageRanges(group, predicates, snapshotID)
		if err != nil {
			return nil, 0, 0, 0
		}
		for _, decision := range decisions {
			switch decision.Decision {
			case "selected":
				selectedPages++
			case "pruned":
				prunedPages++
			case "uncertain":
				uncertainPages++
			}
			if decision.Decision == "uncertain" {
				return nil, selectedPages, prunedPages, uncertainPages
			}
		}
		// No ranges with only pruned decisions is a valid page-index result,
		// but the current row-group decoder still owns the full fallback path.
		// Keep the counters rather than dropping them from diagnostics.
		if len(groupRanges) == 0 {
			continue
		}
		ranges = append(ranges, groupRanges...)
	}
	return ranges, selectedPages, prunedPages, uncertainPages
}

func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	// The reader owns batches that have been decoded but not yet returned.
	// Release only that suffix: a caller may still be consuming the batch most
	// recently returned by Next. This makes early close/cancellation leak-safe
	// without invalidating a live consumer buffer.
	for index := r.idx; index < len(r.batches); index++ {
		r.batches[index].Release()
	}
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
