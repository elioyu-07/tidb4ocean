package join

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestBoundedJoinKeyCollectorDeduplicatesAndTracksNulls(t *testing.T) {
	fieldType := types.NewFieldType(mysql.TypeLonglong)
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{fieldType}, 4)
	chk.AppendInt64(0, 3)
	chk.AppendInt64(0, 1)
	chk.AppendNull(0)
	chk.AppendInt64(0, 3)

	collector := NewBoundedJoinKeyCollector()
	collector.AddChunk(chk, 0, fieldType)
	values, nulls, ok := collector.Values()
	require.True(t, ok)
	require.ElementsMatch(t, []int64{1, 3}, values)
	require.Equal(t, 1, nulls)
}

func TestBoundedJoinKeyCollectorFailsClosedOnUnsupportedType(t *testing.T) {
	fieldType := types.NewFieldType(mysql.TypeVarchar)
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{fieldType}, 1)
	chk.AppendString(0, "not-an-integer")

	collector := NewBoundedJoinKeyCollector()
	collector.AddChunk(chk, 0, fieldType)
	_, _, ok := collector.Values()
	require.False(t, ok)
}

func TestBoundedJoinKeyCollectorTransitionsToRangeAfterExactBudget(t *testing.T) {
	fieldType := types.NewFieldType(mysql.TypeLonglong)
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{fieldType}, 50001)
	for value := int64(0); value < 50001; value++ {
		chk.AppendInt64(0, value)
	}
	collector := NewBoundedJoinKeyCollector()
	collector.AddChunk(chk, 0, fieldType)
	_, _, exact := collector.Values()
	require.False(t, exact)
	minValue, maxValue, rows, ok := collector.Range()
	require.True(t, ok)
	require.Equal(t, int64(0), minValue)
	require.Equal(t, int64(50000), maxValue)
	require.Equal(t, 50001, rows)
}
