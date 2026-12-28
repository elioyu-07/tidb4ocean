package scan

import (
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"sync"
	"time"
)

// PushdownDiagnostic contains truthful, redacted facts about source-side
// operations and the residual work still evaluated by TiDB.
type PushdownDiagnostic struct {
	RequestedOperations    []string
	AcceptedOperations     []string
	ResidualFilter         string
	SelectedUnits          int64
	PrunedUnits            int64
	RetainedUncertainUnits int64
	Rows                   int64
	Bytes                  int64
	Fallbacks              map[string]int64
	PhaseTimings           map[string]time.Duration
	DynamicFilter          *DynamicFilterDiagnostic
}

// DynamicFilterDiagnostic is a redacted summary of adaptive domain collection
// and application. It contains no raw values or source credentials.
type DynamicFilterDiagnostic struct {
	Representation            string
	CollectionMode            string
	TransitionReason          string
	FallbackReason            string
	CollectionDuration        time.Duration
	Completed                 bool
	TimedOut                  bool
	CandidateSplits           int64
	ProcessedSplits           int64
	SkippedSplits             int64
	CandidateRowGroups        int64
	ProcessedRowGroups        int64
	SkippedRowGroups          int64
	Rows                      int64
	Bytes                     int64
	CollectionDistinctValues  int64
	CollectionSerializedBytes int64
	CollectionRangeCount      int64
	SplitEnumerationAccepted  bool
	RowGroupAccepted          bool
	SnapshotID                string
}

func (d PushdownDiagnostic) Redacted() map[string]any {
	return map[string]any{
		"requested_operations":     append([]string(nil), d.RequestedOperations...),
		"accepted_operations":      append([]string(nil), d.AcceptedOperations...),
		"residual_filter":          redactFilter(d.ResidualFilter),
		"selected_units":           d.SelectedUnits,
		"pruned_units":             d.PrunedUnits,
		"retained_uncertain_units": d.RetainedUncertainUnits,
		"rows":                     d.Rows,
		"bytes":                    d.Bytes,
		"fallbacks":                cloneCounters(d.Fallbacks),
		"phase_timings":            cloneDurations(d.PhaseTimings),
		"dynamic_filter":           cloneDynamicFilter(d.DynamicFilter),
	}
}

func cloneDynamicFilter(source *DynamicFilterDiagnostic) map[string]any {
	if source == nil {
		return nil
	}
	return map[string]any{
		"representation": source.Representation, "collection_mode": source.CollectionMode,
		"transition_reason": source.TransitionReason, "fallback_reason": source.FallbackReason,
		"collection_duration": source.CollectionDuration, "completed": source.Completed,
		"timed_out": source.TimedOut, "candidate_splits": source.CandidateSplits,
		"processed_splits": source.ProcessedSplits, "skipped_splits": source.SkippedSplits,
		"candidate_row_groups": source.CandidateRowGroups, "processed_row_groups": source.ProcessedRowGroups,
		"skipped_row_groups": source.SkippedRowGroups, "rows": source.Rows, "bytes": source.Bytes,
		"collection_distinct_values":  source.CollectionDistinctValues,
		"collection_serialized_bytes": source.CollectionSerializedBytes,
		"collection_range_count":      source.CollectionRangeCount,
		"split_enumeration_accepted":  source.SplitEnumerationAccepted,
		"row_group_accepted":          source.RowGroupAccepted,
		"snapshot_id":                 source.SnapshotID,
	}
}

func redactFilter(filter string) string {
	if filter == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(filter))
	return "sha256:" + hex.EncodeToString(digest[:])
}

func cloneCounters(source map[string]int64) map[string]int64 {
	copy := make(map[string]int64, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

// ScanDiagnosticExtension contains redacted facts for the typed batch path.
// It deliberately stores counts and phase names, never object paths, secrets,
// raw predicates, or unpinned snapshot metadata.
type ScanDiagnosticExtension struct {
	BatchCount                int64
	AverageBatchRows          int64
	MaxBatchRows              int64
	TypedVectorDecodeRows     int64
	TypedVectorDecodeBytes    int64
	SelectedColumns           []int
	MaterializedColumns       []int
	SelectionDensity          float64
	LateMaterializationRows   int64
	BatchAggregateRows        int64
	BatchAggregateGroups      int64
	BatchFallbacks            map[string]int64
	BatchAdmissionReasons     map[string]int64
	PhaseTimings              map[string]time.Duration
	MemoryResourceLimitEvents int64
}

func (d ScanDiagnosticExtension) Redacted() map[string]any {
	return map[string]any{
		"batch_count": d.BatchCount, "average_batch_rows": d.AverageBatchRows, "max_batch_rows": d.MaxBatchRows,
		"typed_vector_decode_rows": d.TypedVectorDecodeRows, "typed_vector_decode_bytes": d.TypedVectorDecodeBytes,
		"selected_columns":     append([]int(nil), d.SelectedColumns...),
		"materialized_columns": append([]int(nil), d.MaterializedColumns...),
		"selection_density":    d.SelectionDensity, "late_materialization_rows": d.LateMaterializationRows,
		"batch_aggregate_rows": d.BatchAggregateRows, "batch_aggregate_groups": d.BatchAggregateGroups,
		"batch_fallbacks": cloneCounters(d.BatchFallbacks), "batch_admission_reasons": cloneCounters(d.BatchAdmissionReasons),
		"phase_timings": cloneDurations(d.PhaseTimings), "memory_resource_limit_events": d.MemoryResourceLimitEvents,
	}
}

func cloneDiagnosticExtension(source ScanDiagnosticExtension) ScanDiagnosticExtension {
	clone := source
	clone.SelectedColumns = append([]int(nil), source.SelectedColumns...)
	clone.MaterializedColumns = append([]int(nil), source.MaterializedColumns...)
	clone.BatchFallbacks = cloneCounters(source.BatchFallbacks)
	clone.BatchAdmissionReasons = cloneCounters(source.BatchAdmissionReasons)
	clone.PhaseTimings = cloneDurations(source.PhaseTimings)
	return clone
}

// ScanDiagnostic is a redacted, connector-neutral runtime summary. It contains
// facts needed by EXPLAIN/runtime surfaces, never credential material.
type ScanDiagnostic struct {
	SourceIdentity             SourceIdentity
	SnapshotID                 string
	Pushdown                   PushdownDiagnostic
	Columnar                   ScanDiagnosticExtension
	SelectedFiles              int64
	PrunedFiles                int64
	ReadFiles                  int64
	SelectedRowGroups          int64
	PrunedRowGroups            int64
	RetainedUncertainRowGroups int64
	SelectedPages              int64
	PrunedPages                int64
	RetainedUncertainPages     int64
	SplitCount                 int64
	ActiveWork                 int64
	QueuedWork                 int64
	Rows                       int64
	Bytes                      int64
	RemoteRequests             int64
	RemoteBytes                int64
	Prefetches                 int64
	CacheHits                  int64
	CacheMisses                int64
	CacheEvictions             int64
	MetadataWorkers            int64
	MetadataThreshold          int64
	Concurrency                int64
	Retries                    int64
	Cancellation               bool
	BackpressureEvents         int64
	ResourceLimitEvents        int64
	PhaseTimings               map[string]time.Duration
	FinalState                 State
}

func (d ScanDiagnostic) ClaimsParallel() bool {
	return d.SplitCount > 1 || d.Concurrency > 1
}

func (d ScanDiagnostic) Redacted() map[string]any {
	return map[string]any{
		"catalog_uuid":                  d.SourceIdentity.CatalogUUID,
		"namespace":                     append([]string(nil), d.SourceIdentity.Namespace...),
		"table":                         d.SourceIdentity.Table,
		"snapshot_id":                   d.SnapshotID,
		"pushdown":                      d.Pushdown.Redacted(),
		"columnar":                      d.Columnar.Redacted(),
		"selected_files":                d.SelectedFiles,
		"pruned_files":                  d.PrunedFiles,
		"read_files":                    d.ReadFiles,
		"selected_row_groups":           d.SelectedRowGroups,
		"pruned_row_groups":             d.PrunedRowGroups,
		"retained_uncertain_row_groups": d.RetainedUncertainRowGroups,
		"selected_pages":                d.SelectedPages,
		"pruned_pages":                  d.PrunedPages,
		"retained_uncertain_pages":      d.RetainedUncertainPages,
		"split_count":                   d.SplitCount,
		"active_work":                   d.ActiveWork,
		"queued_work":                   d.QueuedWork,
		"rows":                          d.Rows,
		"bytes":                         d.Bytes,
		"remote_requests":               d.RemoteRequests,
		"remote_bytes":                  d.RemoteBytes,
		"prefetches":                    d.Prefetches,
		"cache_hits":                    d.CacheHits,
		"cache_misses":                  d.CacheMisses,
		"cache_evictions":               d.CacheEvictions,
		"metadata_workers":              d.MetadataWorkers,
		"metadata_threshold":            d.MetadataThreshold,
		"concurrency":                   d.Concurrency,
		"retries":                       d.Retries,
		"cancellation":                  d.Cancellation,
		"backpressure_events":           d.BackpressureEvents,
		"resource_limit_events":         d.ResourceLimitEvents,
		"phase_timings":                 cloneDurations(d.PhaseTimings),
		"final_state":                   d.FinalState,
	}
}

func cloneDurations(source map[string]time.Duration) map[string]time.Duration {
	copy := make(map[string]time.Duration, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

type DiagnosticRecorder struct {
	mu        sync.Mutex
	d         ScanDiagnostic
	sensitive map[string]string
}

func NewDiagnosticRecorder(identity SourceIdentity, snapshotID string) *DiagnosticRecorder {
	return &DiagnosticRecorder{d: ScanDiagnostic{SourceIdentity: identity, SnapshotID: snapshotID, PhaseTimings: make(map[string]time.Duration), Columnar: ScanDiagnosticExtension{BatchFallbacks: make(map[string]int64), BatchAdmissionReasons: make(map[string]int64), PhaseTimings: make(map[string]time.Duration)}}, sensitive: make(map[string]string)}
}
func (r *DiagnosticRecorder) AddColumnarBatch(rows, typedBytes int64) {
	r.mu.Lock()
	r.d.Columnar.BatchCount++
	r.d.Columnar.TypedVectorDecodeRows += rows
	r.d.Columnar.TypedVectorDecodeBytes += typedBytes
	if rows > r.d.Columnar.MaxBatchRows {
		r.d.Columnar.MaxBatchRows = rows
	}
	if r.d.Columnar.BatchCount == 1 {
		r.d.Columnar.AverageBatchRows = rows
	} else {
		total := r.d.Columnar.AverageBatchRows*(r.d.Columnar.BatchCount-1) + rows
		r.d.Columnar.AverageBatchRows = total / r.d.Columnar.BatchCount
	}
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) SetColumnarColumns(selected, materialized []int) {
	r.mu.Lock()
	r.d.Columnar.SelectedColumns = append([]int(nil), selected...)
	r.d.Columnar.MaterializedColumns = append([]int(nil), materialized...)
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) AddColumnarFallback(reason string) {
	if reason == "" {
		reason = "unspecified"
	}
	r.mu.Lock()
	if r.d.Columnar.BatchFallbacks == nil {
		r.d.Columnar.BatchFallbacks = make(map[string]int64)
	}
	r.d.Columnar.BatchFallbacks[reason]++
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) AddColumnarAdmission(reason string) {
	if reason == "" {
		reason = "unspecified"
	}
	r.mu.Lock()
	if r.d.Columnar.BatchAdmissionReasons == nil {
		r.d.Columnar.BatchAdmissionReasons = make(map[string]int64)
	}
	r.d.Columnar.BatchAdmissionReasons[reason]++
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) AddColumnarAggregate(rows, groups int64) {
	r.mu.Lock()
	r.d.Columnar.BatchAggregateRows += rows
	r.d.Columnar.BatchAggregateGroups += groups
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) SetColumnarSelectionDensity(density float64, lateRows int64) {
	r.mu.Lock()
	r.d.Columnar.SelectionDensity = density
	r.d.Columnar.LateMaterializationRows += lateRows
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) AddColumnarPhase(name string, duration time.Duration) {
	if name == "" {
		return
	}
	r.mu.Lock()
	if r.d.Columnar.PhaseTimings == nil {
		r.d.Columnar.PhaseTimings = make(map[string]time.Duration)
	}
	r.d.Columnar.PhaseTimings[name] += duration
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) AddColumnarResourceLimitEvent() {
	r.mu.Lock()
	r.d.Columnar.MemoryResourceLimitEvents++
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) SetPushdownDiagnostic(diagnostic PushdownDiagnostic) {
	r.mu.Lock()
	r.d.Pushdown = PushdownDiagnostic{
		RequestedOperations:    append([]string(nil), diagnostic.RequestedOperations...),
		AcceptedOperations:     append([]string(nil), diagnostic.AcceptedOperations...),
		ResidualFilter:         diagnostic.ResidualFilter,
		SelectedUnits:          diagnostic.SelectedUnits,
		PrunedUnits:            diagnostic.PrunedUnits,
		RetainedUncertainUnits: diagnostic.RetainedUncertainUnits,
		Rows:                   diagnostic.Rows,
		Bytes:                  diagnostic.Bytes,
		Fallbacks:              cloneCounters(diagnostic.Fallbacks),
		PhaseTimings:           cloneDurations(diagnostic.PhaseTimings),
	}
	if diagnostic.DynamicFilter != nil {
		copy := *diagnostic.DynamicFilter
		r.d.Pushdown.DynamicFilter = &copy
	}
	r.mu.Unlock()
}

// AddDynamicFilterSplitSkipped records a split rejected immediately before
// admission. It is intentionally separate from PrunedFiles: a late runtime
// decision may skip a split that was already selected by the manifest planner.
func (r *DiagnosticRecorder) AddDynamicFilterSplitSkipped() {
	r.mu.Lock()
	if r.d.Pushdown.DynamicFilter == nil {
		r.d.Pushdown.DynamicFilter = &DynamicFilterDiagnostic{}
	}
	r.d.Pushdown.DynamicFilter.SkippedSplits++
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) AddDynamicFilterSplitProcessed() {
	r.mu.Lock()
	if r.d.Pushdown.DynamicFilter == nil {
		r.d.Pushdown.DynamicFilter = &DynamicFilterDiagnostic{}
	}
	r.d.Pushdown.DynamicFilter.ProcessedSplits++
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) SetSplitCount(count int64) {
	r.mu.Lock()
	r.d.SplitCount = count
	if r.d.Pushdown.DynamicFilter != nil && r.d.Pushdown.DynamicFilter.CandidateSplits == 0 {
		r.d.Pushdown.DynamicFilter.CandidateSplits = count
	}
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) SetConcurrency(value int64) {
	r.mu.Lock()
	r.d.Concurrency = value
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddFiles(selected, pruned, read int64) {
	r.mu.Lock()
	r.d.SelectedFiles += selected
	r.d.PrunedFiles += pruned
	r.d.ReadFiles += read
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddRowsBytes(rows, bytes int64) {
	r.mu.Lock()
	r.d.Rows += rows
	r.d.Bytes += bytes
	if r.d.Pushdown.DynamicFilter != nil {
		r.d.Pushdown.DynamicFilter.Rows += rows
		r.d.Pushdown.DynamicFilter.Bytes += bytes
	}
	r.mu.Unlock()
}

// AddReadPathMetrics records bounded range/cache/pruning facts for EXPLAIN and
// runtime consumers without exposing object URLs or credentials.
func (r *DiagnosticRecorder) AddReadPathMetrics(remoteRequests, remoteBytes, prefetches, cacheHits, cacheMisses, cacheEvictions, metadataWorkers, metadataThreshold int64) {
	r.mu.Lock()
	r.d.RemoteRequests += remoteRequests
	r.d.RemoteBytes += remoteBytes
	r.d.Prefetches += prefetches
	r.d.CacheHits += cacheHits
	r.d.CacheMisses += cacheMisses
	r.d.CacheEvictions += cacheEvictions
	r.d.MetadataWorkers = metadataWorkers
	r.d.MetadataThreshold = metadataThreshold
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddBatch(rows any, bytes int64) {
	count := int64(0)
	if rows != nil {
		value := reflect.ValueOf(rows)
		if value.Kind() == reflect.Slice || value.Kind() == reflect.Array {
			count = int64(value.Len())
		}
	}
	r.AddRowsBytes(count, bytes)
}
func (r *DiagnosticRecorder) AddReadFile() {
	r.mu.Lock()
	r.d.ReadFiles++
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddRowGroups(selected, pruned, uncertain int64) {
	r.mu.Lock()
	r.d.SelectedRowGroups += selected
	r.d.PrunedRowGroups += pruned
	r.d.RetainedUncertainRowGroups += uncertain
	if r.d.Pushdown.DynamicFilter != nil {
		r.d.Pushdown.DynamicFilter.CandidateRowGroups += selected + pruned + uncertain
		r.d.Pushdown.DynamicFilter.ProcessedRowGroups += selected + pruned + uncertain
		r.d.Pushdown.DynamicFilter.SkippedRowGroups += pruned
	}
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddPages(selected, pruned, uncertain int64) {
	r.mu.Lock()
	r.d.SelectedPages += selected
	r.d.PrunedPages += pruned
	r.d.RetainedUncertainPages += uncertain
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddActive(delta int64) {
	r.mu.Lock()
	r.d.ActiveWork += delta
	if r.d.ActiveWork < 0 {
		r.d.ActiveWork = 0
	}
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) AddQueued(delta int64) {
	r.mu.Lock()
	r.d.QueuedWork += delta
	if r.d.QueuedWork < 0 {
		r.d.QueuedWork = 0
	}
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) RecordBudgetWait(ResourceKind) {
	r.AddBackpressure()
}
func (r *DiagnosticRecorder) AddRetry()        { r.mu.Lock(); r.d.Retries++; r.mu.Unlock() }
func (r *DiagnosticRecorder) AddBackpressure() { r.mu.Lock(); r.d.BackpressureEvents++; r.mu.Unlock() }
func (r *DiagnosticRecorder) AddResourceLimit() {
	r.mu.Lock()
	r.d.ResourceLimitEvents++
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) MarkCancelled() {
	r.mu.Lock()
	r.d.Cancellation = true
	r.d.FinalState = StateCancelled
	if r.d.Pushdown.DynamicFilter != nil {
		r.d.Pushdown.DynamicFilter.Completed = false
	}
	r.mu.Unlock()
}

func (r *DiagnosticRecorder) MarkDynamicFilterTimedOut() {
	r.mu.Lock()
	if r.d.Pushdown.DynamicFilter == nil {
		r.d.Pushdown.DynamicFilter = &DynamicFilterDiagnostic{}
	}
	r.d.Pushdown.DynamicFilter.TimedOut = true
	r.d.Pushdown.DynamicFilter.FallbackReason = "dynamic_filter_timeout"
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) RecordPhase(name string, elapsed time.Duration) {
	r.mu.Lock()
	r.d.PhaseTimings[name] += elapsed
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) SetFinalState(state State) {
	r.mu.Lock()
	r.d.FinalState = state
	if r.d.Pushdown.DynamicFilter != nil {
		r.d.Pushdown.DynamicFilter.Completed = state == StateSucceeded || state == StateFailed
	}
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) SetSensitive(values ...string) {
	r.mu.Lock()
	for _, value := range values {
		r.sensitive[value] = "redacted"
	}
	r.mu.Unlock()
}
func (r *DiagnosticRecorder) Snapshot() ScanDiagnostic {
	r.mu.Lock()
	defer r.mu.Unlock()
	copy := r.d
	copy.PhaseTimings = cloneDurations(r.d.PhaseTimings)
	copy.Columnar = cloneDiagnosticExtension(r.d.Columnar)
	copy.Pushdown.RequestedOperations = append([]string(nil), r.d.Pushdown.RequestedOperations...)
	copy.Pushdown.AcceptedOperations = append([]string(nil), r.d.Pushdown.AcceptedOperations...)
	copy.Pushdown.Fallbacks = cloneCounters(r.d.Pushdown.Fallbacks)
	copy.Pushdown.PhaseTimings = cloneDurations(r.d.Pushdown.PhaseTimings)
	if r.d.Pushdown.DynamicFilter != nil {
		dynamic := *r.d.Pushdown.DynamicFilter
		copy.Pushdown.DynamicFilter = &dynamic
	}
	return copy
}
