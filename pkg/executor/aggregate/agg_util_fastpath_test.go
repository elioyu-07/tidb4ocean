package aggregate

import (
	"testing"
	"unsafe"

	"github.com/pingcap/tidb/pkg/executor/aggfuncs"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestFastModuloGroupKeyMatchesEncodedValues(t *testing.T) {
	sctx := mock.NewContext()
	column := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	constant := &expression.Constant{Value: types.NewIntDatum(10), RetType: types.NewFieldType(mysql.TypeLonglong)}
	item, err := expression.NewFunction(sctx.GetExprCtx(), ast.Mod, types.NewFieldType(mysql.TypeLonglong), column, constant)
	require.NoError(t, err)
	input := chunk.NewChunkWithCapacity([]*types.FieldType{column.RetType}, 3)
	for _, value := range []int64{11, 22, 30} {
		datum := types.NewIntDatum(value)
		input.AppendDatum(0, &datum)
	}
	keys, ok, err := fastModuloGroupKey(sctx, input, make([][]byte, 3), item, item.GetType(sctx.GetExprCtx().GetEvalCtx()))
	require.NoError(t, err)
	require.True(t, ok)
	expectedColumn, err := expression.GetColumn(types.ETInt, 3)
	require.NoError(t, err)
	for _, value := range []int64{1, 2, 0} {
		expectedColumn.AppendInt64(value)
	}
	expected, err := codec.HashGroupKey(sctx.GetSessionVars().StmtCtx.TimeZone(), 3, expectedColumn, make([][]byte, 3), item.GetType(sctx.GetExprCtx().GetEvalCtx()))
	require.NoError(t, err)
	expression.PutColumn(expectedColumn)
	for i := range keys {
		require.Equal(t, expected[i], keys[i])
	}
}

func TestGroupRowsByPartialResultPreservesOrder(t *testing.T) {
	input := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 4)
	for value := int64(0); value < 4; value++ {
		datum := types.NewIntDatum(value)
		input.AppendDatum(0, &datum)
	}
	var first, second int
	firstResult := aggfuncs.PartialResult(unsafe.Pointer(&first))
	secondResult := aggfuncs.PartialResult(unsafe.Pointer(&second))
	rows := [][]aggfuncs.PartialResult{
		{firstResult},
		{secondResult},
		{firstResult},
		{secondResult},
	}

	groups := groupRowsByPartialResult(input, rows)
	require.Len(t, groups, 2)
	require.Equal(t, firstResult, groups[0].partialResults[0])
	require.Equal(t, secondResult, groups[1].partialResults[0])
	require.Equal(t, []int64{0, 2}, []int64{groups[0].rows[0].GetInt64(0), groups[0].rows[1].GetInt64(0)})
	require.Equal(t, []int64{1, 3}, []int64{groups[1].rows[0].GetInt64(0), groups[1].rows[1].GetInt64(0)})
}
