package scan

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestScanDiagnosticIncludesCommonFactsAndOneSplitNotParallel(t *testing.T) {
	d := NewDiagnosticRecorder(SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "events"}, "101")
	d.SetSplitCount(1)
	d.SetConcurrency(1)
	d.AddFiles(2, 1, 1)
	d.AddRowsBytes(10, 2048)
	d.AddRetry()
	d.RecordPhase("read", 10*time.Millisecond)
	d.SetFinalState(StateSucceeded)
	snapshot := d.Snapshot()
	if snapshot.SplitCount != 1 || snapshot.Concurrency != 1 || snapshot.Rows != 10 || snapshot.Bytes != 2048 {
		t.Fatalf("unexpected diagnostic: %#v", snapshot)
	}
	if snapshot.ClaimsParallel() {
		t.Fatal("one split must not claim parallel work")
	}
	if snapshot.PhaseTimings["read"] != 10*time.Millisecond {
		t.Fatal("read phase timing missing")
	}
}

func TestScanDiagnosticRedactionOmitsSecrets(t *testing.T) {
	d := NewDiagnosticRecorder(SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "events"}, "101")
	d.SetSensitive("token", "signed-url", "authorization-header")
	redacted := d.Snapshot().Redacted()
	for _, key := range []string{"token", "signed-url", "authorization-header", "credential", "secret"} {
		if _, ok := redacted[key]; ok {
			t.Fatalf("sensitive key %q leaked: %#v", key, redacted)
		}
	}
	if redacted["snapshot_id"] != "101" {
		t.Fatalf("snapshot fact missing: %#v", redacted)
	}
}

func TestScanDiagnosticTracksCancellationAndLimits(t *testing.T) {
	d := NewDiagnosticRecorder(SourceIdentity{}, "101")
	d.AddBackpressure()
	d.AddResourceLimit()
	d.MarkCancelled()
	snapshot := d.Snapshot()
	if !snapshot.Cancellation || snapshot.BackpressureEvents != 1 || snapshot.ResourceLimitEvents != 1 {
		t.Fatalf("unexpected terminal counters: %#v", snapshot)
	}
}

func TestScanDiagnosticTracksReadPathMetrics(t *testing.T) {
	d := NewDiagnosticRecorder(SourceIdentity{}, "101")
	d.AddReadPathMetrics(3, 4096, 2, 4, 1, 1, 2, 8)
	redacted := d.Snapshot().Redacted()
	if redacted["remote_requests"] != int64(3) || redacted["remote_bytes"] != int64(4096) || redacted["cache_hits"] != int64(4) || redacted["metadata_workers"] != int64(2) || redacted["metadata_threshold"] != int64(8) {
		t.Fatalf("read-path metrics missing: %#v", redacted)
	}
}

func TestScanDiagnosticTracksPageIndexFacts(t *testing.T) {
	d := NewDiagnosticRecorder(SourceIdentity{}, "101")
	d.AddPages(4, 7, 2)
	redacted := d.Snapshot().Redacted()
	if redacted["selected_pages"] != int64(4) || redacted["pruned_pages"] != int64(7) || redacted["retained_uncertain_pages"] != int64(2) {
		t.Fatalf("page-index metrics missing: %#v", redacted)
	}
}

func TestPushdownDiagnosticRedactsAndTracksTruthfulOperations(t *testing.T) {
	diagnostic := PushdownDiagnostic{
		RequestedOperations:    []string{"projection", "filter"},
		AcceptedOperations:     []string{"projection"},
		ResidualFilter:         "id = 12345 AND token = 'secret'",
		SelectedUnits:          2,
		PrunedUnits:            3,
		RetainedUncertainUnits: 1,
		Rows:                   10,
		Bytes:                  2048,
		Fallbacks:              map[string]int64{"filter_unsupported": 1},
		PhaseTimings:           map[string]time.Duration{"prune": time.Millisecond},
	}
	redacted := diagnostic.Redacted()
	if redacted["requested_operations"].([]string)[1] != "filter" || redacted["accepted_operations"].([]string)[0] != "projection" || redacted["residual_filter"] == "id = 12345 AND token = 'secret'" || redacted["selected_units"] != int64(2) || redacted["pruned_units"] != int64(3) || redacted["retained_uncertain_units"] != int64(1) || redacted["rows"] != int64(10) || redacted["bytes"] != int64(2048) {
		t.Fatalf("unexpected pushdown diagnostic: %#v", redacted)
	}
	if _, leaked := redacted["authorization_header"]; leaked {
		t.Fatal("diagnostic must not expose credentials")
	}
}

func TestPushdownDiagnosticNeverIncludesProviderPayloadsOrCredentials(t *testing.T) {
	diagnostic := PushdownDiagnostic{
		ResidualFilter: "authorization='Bearer super-secret' AND url='https://signed.example/x?sig=secret'",
		Fallbacks:      map[string]int64{"metadata_corrupt": 1},
	}
	redacted := diagnostic.Redacted()
	value, ok := redacted["residual_filter"].(string)
	if !ok || value == diagnostic.ResidualFilter || value == "" {
		t.Fatalf("residual filter was not hashed: %#v", redacted)
	}
	for _, secret := range []string{"super-secret", "signed.example", "Bearer", "sig=secret"} {
		if strings.Contains(value, secret) {
			t.Fatalf("secret %q leaked in diagnostic %q", secret, value)
		}
	}
}

func TestPushdownDiagnosticIncludesAdaptiveFilterFactsWithoutKeys(t *testing.T) {
	diagnostic := PushdownDiagnostic{DynamicFilter: &DynamicFilterDiagnostic{
		Representation: "range", CollectionMode: "pre_partitioned",
		TransitionReason: "exact_limit_exceeded", CollectionDuration: 2 * time.Millisecond,
		Completed: true, CandidateSplits: 14, ProcessedSplits: 1, SkippedSplits: 13,
		CandidateRowGroups: 14, ProcessedRowGroups: 1, SkippedRowGroups: 13,
		Rows: 100, Bytes: 4096, CollectionDistinctValues: 50001,
		CollectionSerializedBytes: 400008, CollectionRangeCount: 1,
		SplitEnumerationAccepted: true, RowGroupAccepted: true, SnapshotID: "101",
	}}
	redacted := diagnostic.Redacted()
	value, ok := redacted["dynamic_filter"].(map[string]any)
	if !ok || value["representation"] != "range" || value["skipped_splits"] != int64(13) || value["completed"] != true {
		t.Fatalf("adaptive filter facts missing: %#v", redacted)
	}
	if value["collection_distinct_values"] != int64(50001) || value["split_enumeration_accepted"] != true || value["snapshot_id"] != "101" {
		t.Fatalf("adaptive threshold/stage facts missing: %#v", value)
	}
	if _, leaked := value["values"]; leaked {
		t.Fatal("raw filter values must not be present")
	}
}

func TestScanDiagnosticCalibrateUsesOnlyObservedCounters(t *testing.T) {
	diagnostic := ScanDiagnostic{
		Rows:           100,
		Bytes:          1000,
		RemoteRequests: 4,
		PhaseTimings: map[string]time.Duration{
			"decode":   20 * time.Millisecond,
			"read":     40 * time.Millisecond,
			"manifest": 3 * time.Millisecond,
			"footer":   2 * time.Millisecond,
		},
	}
	calibration, ok := diagnostic.Calibrate()
	if !ok || calibration.Rows != 100 || calibration.Bytes != 1000 {
		t.Fatalf("unexpected calibration: %#v, ok=%v", calibration, ok)
	}
	if calibration.DecodeNanosPerRow != float64(200*time.Microsecond) ||
		calibration.ReadNanosPerByte != float64(40*time.Microsecond) ||
		calibration.ReadNanosPerReq != float64(10*time.Millisecond) ||
		calibration.ManifestNanos != float64(3*time.Millisecond) ||
		calibration.FooterNanos != float64(2*time.Millisecond) {
		t.Fatalf("unexpected calibration rates: %#v", calibration)
	}

	missing, ok := (ScanDiagnostic{PhaseTimings: map[string]time.Duration{"read": time.Millisecond}}).Calibrate()
	if ok || missing.DecodeNanosPerRow != 0 || missing.ReadNanosPerByte != 0 {
		t.Fatalf("incomplete diagnostic must not calibrate: %#v, ok=%v", missing, ok)
	}
}

func TestColumnarDiagnosticExtensionIsRedactedAndSnapshotStable(t *testing.T) {
	recorder := NewDiagnosticRecorder(SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"}, "snapshot-1")
	recorder.AddColumnarBatch(100, 800)
	recorder.AddColumnarBatch(50, 400)
	recorder.SetColumnarColumns([]int{0}, []int{0, 1})
	recorder.SetColumnarSelectionDensity(0.25, 25)
	recorder.AddColumnarFallback("missing_page_index")
	recorder.AddColumnarAdmission("batch_beneficial")
	recorder.AddColumnarAggregate(50, 4)
	recorder.AddColumnarPhase("decode", time.Millisecond)
	diagnostic := recorder.Snapshot()
	require.Equal(t, int64(2), diagnostic.Columnar.BatchCount)
	require.Equal(t, int64(75), diagnostic.Columnar.AverageBatchRows)
	require.Equal(t, int64(100), diagnostic.Columnar.MaxBatchRows)
	require.Equal(t, int64(150), diagnostic.Columnar.TypedVectorDecodeRows)
	require.Equal(t, int64(1200), diagnostic.Columnar.TypedVectorDecodeBytes)
	require.Equal(t, int64(25), diagnostic.Columnar.LateMaterializationRows)
	redacted := diagnostic.Redacted()
	columnar, ok := redacted["columnar"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, int64(2), columnar["batch_count"])
	require.NotContains(t, redacted, "credential")
	require.NotContains(t, redacted, "endpoint")
	diagnostic.Columnar.BatchFallbacks["changed"] = 100
	require.Equal(t, int64(1), recorder.Snapshot().Columnar.BatchFallbacks["missing_page_index"])
}
