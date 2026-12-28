package parquet

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestFilterColumnarBatchPreservesNullLogicAndOrder(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 2, 2, 4}, []bool{true, false, true, true}),
	}, []int{0}, "snapshot-1", "schema-1")
	require.NoError(t, err)
	selection, err := FilterColumnarBatch(batch, []MetadataPredicate{{Column: 0, Operation: PredicateEqual, Value: int64(2)}}, "batch-1")
	require.NoError(t, err)
	require.Equal(t, []int{2}, selection.Positions)
	require.Equal(t, []int{2}, batch.Selection)
	selected, err := batch.SelectRows(selection.Positions)
	require.NoError(t, err)
	rows, err := selected.MaterializeRows()
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(2), rows[0][0].GetInt64())
}

func TestFilterColumnarBatchSupportsRangeAndNullPredicates(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 2, 3, 4}, []bool{true, false, true, true}),
	}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	selection, err := FilterColumnarBatch(batch, []MetadataPredicate{{Column: 0, Operation: PredicateIsNull}}, "batch-1")
	require.NoError(t, err)
	require.Equal(t, []int{1}, selection.Positions)
	batch, err = external.NewTypedColumnarBatch(4, []external.ColumnVector{
		external.NewInt64ColumnVector([]int64{1, 2, 3, 4}, []bool{true, false, true, true}),
	}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	selection, err = FilterColumnarBatch(batch, []MetadataPredicate{{Column: 0, Operation: PredicateGreaterEqual, Value: int64(3)}}, "batch-1")
	require.NoError(t, err)
	require.Equal(t, []int{2, 3}, selection.Positions)
}

func TestFilterColumnarBatchUnsupportedPredicateRequestsFallback(t *testing.T) {
	batch, err := external.NewTypedColumnarBatch(1, []external.ColumnVector{external.NewInt64ColumnVector([]int64{1}, nil)}, nil, "snapshot-1", "schema-1")
	require.NoError(t, err)
	_, err = FilterColumnarBatch(batch, []MetadataPredicate{{Column: 0, Operation: PredicateOperation("regex"), Value: "1"}}, "batch-1")
	require.ErrorIs(t, err, ErrColumnarFilterUnsupported)
	require.Empty(t, batch.Selection)
}
