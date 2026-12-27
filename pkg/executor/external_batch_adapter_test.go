package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestExternalBatchEnvelopeConversionPreservesRowsAndNulls(t *testing.T) {
	batch, err := external.EnvelopeFromExternalBatch("split", "101", "schema", external.ExternalBatch{
		Rows: [][]types.Datum{{types.NewIntDatum(1), types.NewDatum(nil)}, {types.NewIntDatum(2), types.NewStringDatum("x")}}, Bytes: 42,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Deliver())
	rows, err := batch.MaterializeRows()
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.True(t, rows[0][1].IsNull())
	require.Equal(t, int64(42), batch.Bytes)
}
