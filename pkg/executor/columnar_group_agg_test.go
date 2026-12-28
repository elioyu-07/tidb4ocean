package executor

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestColumnarGroupAggTypedBatchAggregatesWithoutDatumColumns(t *testing.T) {
	executor := &ColumnarGroupAggExec{groups: make(map[columnarGroupAggKey]*columnarGroupAggState)}
	group := external.NewInt64ColumnVector([]int64{1, 1, 2}, nil)
	sum := external.NewInt64ColumnVector([]int64{10, 20, 30}, nil)
	first := external.NewInt64ColumnVector([]int64{100, 101, 200}, nil)
	require.NoError(t, executor.aggregateTypedBatch(context.Background(), group, sum, first, 3))
	require.Equal(t, int64(2), executor.groups[columnarGroupAggKey{value: 1}].count)
	require.Equal(t, int64(30), executor.groups[columnarGroupAggKey{value: 1}].sum)
	require.Equal(t, int64(30), executor.groups[columnarGroupAggKey{value: 2}].sum)
}

func TestColumnarGroupAggTypedBatchHonorsNullsAndCancellation(t *testing.T) {
	executor := &ColumnarGroupAggExec{groups: make(map[columnarGroupAggKey]*columnarGroupAggState)}
	group := external.NewInt64ColumnVector([]int64{1, 2}, []bool{true, false})
	sum := external.NewInt64ColumnVector([]int64{10, 20}, []bool{false, true})
	first := external.NewInt64ColumnVector([]int64{100, 200}, nil)
	require.NoError(t, executor.aggregateTypedBatch(context.Background(), group, sum, first, 2))
	require.True(t, executor.groups[columnarGroupAggKey{value: 1}].sumSeen == false)
	require.Equal(t, int64(20), executor.groups[columnarGroupAggKey{null: true}].sum)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, executor.aggregateTypedBatch(ctx, group, sum, first, 2), context.Canceled)
}
