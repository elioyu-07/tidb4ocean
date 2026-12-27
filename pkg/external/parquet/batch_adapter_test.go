package parquet

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestEnvelopeFromBatchPreservesParquetRows(t *testing.T) {
	envelope, err := EnvelopeFromBatch("split", "101", "schema", external.ExternalBatch{
		Rows: [][]types.Datum{{types.NewIntDatum(1)}}, Bytes: 8,
	})
	require.NoError(t, err)
	require.NoError(t, envelope.Deliver())
	rows, err := envelope.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(1), rows[0][0].GetInt64())
	require.Equal(t, int64(8), envelope.Bytes)
}
