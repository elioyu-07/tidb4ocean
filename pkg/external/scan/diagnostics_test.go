package scan

import (
	"testing"
	"time"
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
