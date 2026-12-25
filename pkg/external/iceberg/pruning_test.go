package iceberg

import (
	"testing"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/stretchr/testify/require"
)

func TestPruningDecisionValidationRequiresPinnedMetadataProof(t *testing.T) {
	decision := PruningDecision{
		UnitID:               "file-a#row-group-0",
		Decision:             DecisionPruned,
		MetadataSource:       MetadataMinMax,
		PredicateFingerprint: "sha256:abc",
		Reason:               "max(id) < lower bound",
		SourceIdentity:       externalscan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"},
		SnapshotID:           "42",
		SchemaFingerprint:    "schema-1",
	}
	if err := decision.Validate(); err != nil {
		t.Fatalf("valid pruning decision rejected: %v", err)
	}
	decision.SchemaFingerprint = ""
	if err := decision.Validate(); err == nil {
		t.Fatal("missing schema binding must be rejected")
	}
}

func TestEvaluatePruningEmitsSelectedPrunedUncertainAndEmpty(t *testing.T) {
	identity := externalscan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"}
	tasks := []ScanTask{{SnapshotID: "42", Manifest: "manifest-a", DataFiles: []string{"selected.parquet", "pruned.parquet", "uncertain.parquet"}}}
	selected, decisions, err := EvaluatePruning(tasks, func(task ScanTask) (PruneOutcome, MetadataSource, string) {
		switch task.DataFiles[0] {
		case "pruned.parquet":
			return PruneExcluded, MetadataMinMax, "max(id) below predicate lower bound"
		case "uncertain.parquet":
			return PruneUncertain, MetadataMinMax, "statistics incomplete; retain"
		default:
			return PruneSelected, MetadataPartition, "partition may match"
		}
	}, identity, "42", "schema-1", "sha256:predicate")
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.Equal(t, []string{"selected.parquet", "uncertain.parquet"}, selected[0].DataFiles)
	require.Len(t, decisions, 3)
	require.Equal(t, DecisionPruned, decisions[1].Decision)
	require.Equal(t, DecisionRetainedUncertain, decisions[2].Decision)

	empty, emptyDecisions, err := EvaluatePruning(tasks, func(ScanTask) (PruneOutcome, MetadataSource, string) {
		return PruneExcluded, MetadataPartition, "partition mismatch"
	}, identity, "42", "schema-1", "sha256:predicate")
	require.NoError(t, err)
	require.Empty(t, empty)
	require.Len(t, emptyDecisions, 3)
}

func TestEvaluateTaskPruningUsesPartitionAndFileBounds(t *testing.T) {
	identity := externalscan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"}
	tasks := []ScanTask{{SnapshotID: "42", Manifest: "manifest", DataFiles: []string{"us.parquet"}, PartitionValues: map[string]any{"region": "us"}},
		{SnapshotID: "42", Manifest: "manifest-unknown", DataFiles: []string{"unknown.parquet"}},
		{SnapshotID: "42", Manifest: "manifest-2", DataFiles: []string{"bounded.parquet"}, LowerBounds: map[string]any{"region": "aa"}, UpperBounds: map[string]any{"region": "zz"}}}
	selected, decisions, err := EvaluateTaskPruning(tasks, []PartitionPredicate{{Column: "region", Operation: "equal", Value: "eu"}}, identity, "42", "schema")
	require.NoError(t, err)
	// The first task's partition transform proves that file is outside the
	// requested region; the second has no metadata and is retained uncertain.
	require.Len(t, selected, 2)
	require.Equal(t, "unknown.parquet", selected[0].DataFiles[0])
	require.Len(t, decisions, 3)
	require.Equal(t, DecisionPruned, decisions[0].Decision)
	require.Equal(t, DecisionRetainedUncertain, decisions[1].Decision)
}
