package scan

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func validSplit() ScanSplit {
	return ScanSplit{
		ContractVersion:   1,
		SplitID:           "split-001",
		SourceIdentity:    SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "events"},
		VirtualObjectID:   42,
		SchemaFingerprint: "schema-abc",
		SnapshotID:        "101",
		ManifestList:      "manifest-101",
		Range:             FileRange{Path: "s3://bucket/events/part-0.parquet"},
		AuthorizationRef:  "cred-lake",
		ResultOwner:       "owner-001",
	}
}

func TestScanSplitValidateAcceptsFileRange(t *testing.T) {
	if err := validSplit().Validate(); err != nil {
		t.Fatalf("valid split rejected: %v", err)
	}
}

func TestScanSplitValidateRejectsMissingIdentity(t *testing.T) {
	split := validSplit()
	split.SnapshotID = ""
	if err := split.Validate(); err == nil {
		t.Fatal("split without snapshot must fail validation")
	}
}

func TestScanSplitValidateRejectsUnknownContractVersion(t *testing.T) {
	split := validSplit()
	split.ContractVersion = 99
	if err := split.Validate(); err == nil {
		t.Fatal("unknown contract version must fail validation")
	}
}

func TestScanSplitValidateRejectsFutureRangeForV1Execution(t *testing.T) {
	split := validSplit()
	split.Range = RowGroupRange{Path: "file.parquet", RowGroup: 1}
	if err := split.ValidateForV1(); err == nil {
		t.Fatal("row-group range must be rejected by V1 execution")
	}
}

func TestPinnedSnapshotContextRejectsSplitMismatch(t *testing.T) {
	ctx := PinnedSnapshotContext{
		SourceIdentity:    validSplit().SourceIdentity,
		VirtualObjectID:   42,
		SchemaFingerprint: "schema-abc",
		SnapshotID:        "101",
		ManifestList:      "manifest-101",
	}
	split := validSplit()
	split.SnapshotID = "102"
	if err := ctx.ValidateSplit(split); err == nil {
		t.Fatal("snapshot mismatch must fail closed")
	}
}

func TestPinnedSnapshotContextRejectsSchemaAndPartitionSpecRollover(t *testing.T) {
	ctx := PinnedSnapshotContext{
		SourceIdentity: validSplit().SourceIdentity, VirtualObjectID: 42,
		SchemaID: 7, PartitionSpecID: 3, SchemaFingerprint: "schema-abc",
		SnapshotID: "101", ManifestList: "manifest-101",
	}
	split := validSplit()
	split.SchemaID, split.PartitionSpecID = 8, 3
	require.ErrorIs(t, ctx.ValidateSplit(split), ErrSchemaMismatch)
	split.SchemaID, split.PartitionSpecID = 7, 4
	require.ErrorIs(t, ctx.ValidateSplit(split), ErrIdentityMismatch)
}

func TestControllerStateTerminalTransitions(t *testing.T) {
	controller := NewController(nil)
	if controller.State() != StatePlanned {
		t.Fatalf("new controller state = %s, want planned", controller.State())
	}
	if err := controller.Start(); err != nil {
		t.Fatal(err)
	}
	if err := controller.Fail(context.Canceled); err != nil {
		t.Fatal(err)
	}
	if controller.State() != StateFailed {
		t.Fatalf("failed controller state = %s, want failed", controller.State())
	}
	if err := controller.Succeed(); err == nil {
		t.Fatal("terminal controller must not transition to succeeded")
	}
}

func TestScanSplitJSONRoundTripPreservesTypedRange(t *testing.T) {
	original := validSplit()
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var restored ScanSplit
	if err := json.Unmarshal(encoded, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.SplitID != original.SplitID || restored.SnapshotID != original.SnapshotID {
		t.Fatalf("restored split identity = %#v, want %#v", restored, original)
	}
	if restored.Range == nil || restored.Range.Kind() != "file" {
		t.Fatalf("restored range = %#v, want file range", restored.Range)
	}
}

func TestSelectionVectorValidatesOrderAndIdentity(t *testing.T) {
	selection := SelectionVector{BatchID: "batch", SnapshotID: "snapshot", RowCount: 4, Positions: []int{0, 2, 3}}
	require.NoError(t, selection.Validate())
	_, err := (SelectionVector{BatchID: "batch", SnapshotID: "snapshot", RowCount: 4, Positions: []int{2, 1}}).Apply(selection)
	require.ErrorIs(t, err, ErrInvalidSelection)
	applied, err := selection.Apply(SelectionVector{BatchID: "batch", SnapshotID: "snapshot", RowCount: 4, Positions: []int{0, 2, 3}})
	require.NoError(t, err)
	require.Equal(t, selection.Positions, applied.Positions)
}

func TestBatchReadPlanRetainsUncertainFallbackReason(t *testing.T) {
	plan := BatchReadPlan{BatchID: "batch", Snapshot: PinnedSnapshotContext{SourceIdentity: SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"}, VirtualObjectID: 1, SchemaFingerprint: "schema", SnapshotID: "snapshot", ManifestList: "manifest"}, SchemaFingerprint: "schema", Uncertain: true, FallbackReason: "missing_page_index"}
	require.NoError(t, plan.Validate())
	plan.FallbackReason = ""
	require.ErrorIs(t, plan.Validate(), ErrInvalidReadPlan)
}

func TestAggregateMergeRejectsDifferentSnapshots(t *testing.T) {
	base := BatchAggregateState{Identity: AggregateIdentity{Expression: "sum(id)", SnapshotID: "snapshot-a", SchemaFingerprint: "schema"}, InputColumn: 0, Count: 1, Sum: 3, InputRows: 1, Partial: true}
	other := base
	other.Identity.SnapshotID = "snapshot-b"
	_, err := MergeAggregateStates(base, other)
	require.ErrorIs(t, err, ErrAggregateMismatch)
}
