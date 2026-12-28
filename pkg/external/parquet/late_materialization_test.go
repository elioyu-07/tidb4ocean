package parquet

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/stretchr/testify/require"
)

func pinnedColumnarSnapshot() externalscan.PinnedSnapshotContext {
	return externalscan.PinnedSnapshotContext{SourceIdentity: externalscan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"}, VirtualObjectID: 1, SchemaFingerprint: "schema-1", SnapshotID: "snapshot-1", ManifestList: "manifest"}
}

func TestBuildReadPlanRetainsRowsWhenOptionalIndexIsUncertain(t *testing.T) {
	plan, err := BuildReadPlan(ColumnarReadPlanRequest{BatchID: "batch", Snapshot: pinnedColumnarSnapshot(), SchemaFingerprint: "schema-1", FilterColumns: []int{0}, ProjectionColumns: []int{1}, CandidateRowGroups: []int{0}, TotalRowGroups: 10, Uncertain: true, FallbackReason: "missing_page_index", ObjectPath: "orders.parquet"})
	require.NoError(t, err)
	require.False(t, ReadPlanAdmitted(plan))
	require.True(t, plan.Uncertain)
	require.Equal(t, "missing_page_index", plan.FallbackReason)
}

func TestBuildReadPlanUsesPageRangesOnlyWhenCostGateAdmits(t *testing.T) {
	plan, err := BuildReadPlan(ColumnarReadPlanRequest{BatchID: "batch", Snapshot: pinnedColumnarSnapshot(), SchemaFingerprint: "schema-1", FilterColumns: []int{0}, ProjectionColumns: []int{1}, CandidateRowGroups: []int{2}, TotalRowGroups: 10, IndexProof: "page_index", SelectedPageRanges: []PageReadRange{{Offset: 100, Length: 10}}, ObjectPath: "orders.parquet"})
	require.NoError(t, err)
	require.True(t, ReadPlanAdmitted(plan))
	require.Len(t, plan.SelectedPageRanges, 1)
	require.Equal(t, "orders.parquet", plan.SelectedPageRanges[0].Path)

	plan, err = BuildReadPlan(ColumnarReadPlanRequest{BatchID: "batch", Snapshot: pinnedColumnarSnapshot(), SchemaFingerprint: "schema-1", FilterColumns: []int{0}, ProjectionColumns: []int{1}, CandidateRowGroups: []int{0, 1, 2, 3, 4, 5, 6, 7}, TotalRowGroups: 10, IndexProof: "page_index", SelectedPageRanges: []PageReadRange{{Offset: 100, Length: 10}}, ObjectPath: "orders.parquet"})
	require.NoError(t, err)
	require.False(t, ReadPlanAdmitted(plan))
	require.Equal(t, "cost_exceeds_expected_savings", plan.FallbackReason)
}

func TestSelectRowsDoesNotMaterializeRejectedPayloadRows(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 2, 3, 4}, nil),
		external.NewStringColumnVector([]string{"wide-a", "wide-b", "wide-c", "wide-d"}, nil),
	}, []int{0, 1}, "snapshot-1", "schema-1")
	require.NoError(t, err)
	selected, err := batch.SelectRows([]int{1, 3})
	require.NoError(t, err)
	require.Empty(t, selected.Columns)
	require.Len(t, selected.TypedColumns, 2)
	rows, err := selected.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(2), rows[0][0].GetInt64())
	require.Equal(t, "wide-d", rows[1][1].GetString())
	require.Equal(t, 2, selected.RowCount)
}
