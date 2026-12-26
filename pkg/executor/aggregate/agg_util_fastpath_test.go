package aggregate

import (
	"testing"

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
