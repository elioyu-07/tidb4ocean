package scan

import (
	"reflect"
	"sync"
	"time"
)

// ScanDiagnostic is a redacted, connector-neutral runtime summary. It contains
// facts needed by EXPLAIN/runtime surfaces, never credential material.
type ScanDiagnostic struct {
	SourceIdentity      SourceIdentity
	SnapshotID          string
	SelectedFiles       int64
	PrunedFiles         int64
	ReadFiles           int64
	SplitCount          int64
	ActiveWork          int64
	QueuedWork          int64
	Rows                int64
	Bytes               int64
	Concurrency         int64
	Retries             int64
	Cancellation        bool
	BackpressureEvents  int64
	ResourceLimitEvents int64
	PhaseTimings        map[string]time.Duration
	FinalState          State
}

func (d ScanDiagnostic) ClaimsParallel() bool {
	return d.SplitCount > 1 || d.Concurrency > 1
}

func (d ScanDiagnostic) Redacted() map[string]any {
	return map[string]any{
		"catalog_uuid":          d.SourceIdentity.CatalogUUID,
		"namespace":             append([]string(nil), d.SourceIdentity.Namespace...),
		"table":                 d.SourceIdentity.Table,
		"snapshot_id":           d.SnapshotID,
		"selected_files":        d.SelectedFiles,
		"pruned_files":          d.PrunedFiles,
		"read_files":            d.ReadFiles,
		"split_count":           d.SplitCount,
		"active_work":           d.ActiveWork,
		"queued_work":           d.QueuedWork,
		"rows":                  d.Rows,
		"bytes":                 d.Bytes,
		"concurrency":           d.Concurrency,
		"retries":               d.Retries,
		"cancellation":          d.Cancellation,
		"backpressure_events":   d.BackpressureEvents,
		"resource_limit_events": d.ResourceLimitEvents,
		"phase_timings":         cloneDurations(d.PhaseTimings),
		"final_state":           d.FinalState,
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
	return &DiagnosticRecorder{d: ScanDiagnostic{SourceIdentity: identity, SnapshotID: snapshotID, PhaseTimings: make(map[string]time.Duration)}, sensitive: make(map[string]string)}
}
func (r *DiagnosticRecorder) SetSplitCount(count int64) {
	r.mu.Lock()
	r.d.SplitCount = count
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
	return copy
}
