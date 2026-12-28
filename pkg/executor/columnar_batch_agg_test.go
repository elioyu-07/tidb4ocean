package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/stretchr/testify/require"
)

func TestPartialAggregateColumnarBatchCountSumAndNulls(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 2, 3, 4}, []bool{true, false, true, true}),
	}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	state, err := PartialAggregateColumnarBatch(batch, ColumnarAggregateSpec{Expression: "count(*),sum(id)", GroupColumn: -1, InputColumn: 0, CountStar: true, Sum: true, SnapshotID: "snapshot-1", SchemaFingerprint: "schema-1"})
	require.NoError(t, err)
	require.Equal(t, int64(4), state.Count)
	require.Equal(t, int64(8), state.Sum)
	require.True(t, state.SumSeen)
	require.Equal(t, int64(4), state.InputRows)
}

func TestPartialAggregateColumnarBatchSimpleGroupBy(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 1, 2, 2}, nil),
		external.NewInt64ColumnVector([]int64{10, 20, 30, 40}, nil),
	}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	state, err := PartialAggregateColumnarBatch(batch, ColumnarAggregateSpec{Expression: "group by k,sum(v)", GroupColumn: 0, InputColumn: 1, Sum: true, SnapshotID: "snapshot-1", SchemaFingerprint: "schema-1"})
	require.NoError(t, err)
	require.Equal(t, int64(2), state.GroupCounts[`"1"`])
	require.Equal(t, int64(30), state.GroupSums[`"1"`])
	require.Equal(t, int64(2), state.GroupCounts[`"2"`])
	require.Equal(t, int64(70), state.GroupSums[`"2"`])
}

func TestPartialAggregateColumnarBatchRejectsUnsupportedAndOverflow(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewStringColumnVector([]string{"not-int"}, nil)}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	_, err = PartialAggregateColumnarBatch(batch, ColumnarAggregateSpec{Expression: "sum(v)", GroupColumn: -1, InputColumn: 0, Sum: true, SnapshotID: "snapshot-1", SchemaFingerprint: "schema-1"})
	require.ErrorIs(t, err, externalscan.ErrAggregateFallback)

	overflow, err := external.NewTypedColumnarBatch(2, []external.ColumnVector{external.NewInt64ColumnVector([]int64{int64(^uint64(0) >> 1), 1}, nil)}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	_, err = PartialAggregateColumnarBatch(overflow, ColumnarAggregateSpec{Expression: "sum(v)", GroupColumn: -1, InputColumn: 0, Sum: true, SnapshotID: "snapshot-1", SchemaFingerprint: "schema-1"})
	require.ErrorIs(t, err, externalscan.ErrAggregateFallback)
}
