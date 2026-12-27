package external

import (
	"testing"

	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestBatchEnvelopeRowLifecycle(t *testing.T) {
	batch, err := NewRowBatchEnvelope("split-a", "101", "schema-a", [][]types.Datum{{types.NewIntDatum(7)}})
	require.NoError(t, err)
	require.Equal(t, BatchStatePlanned, batch.State())
	require.NoError(t, batch.Deliver())
	require.Equal(t, BatchStateDelivered, batch.State())
	rows, err := batch.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(7), rows[0][0].GetInt64())
	require.NoError(t, batch.Release())
	require.Equal(t, BatchStateReleased, batch.State())
	require.NoError(t, batch.Release())
	_, err = batch.MaterializeRows()
	require.ErrorIs(t, err, ErrBatchReleased)
}

func TestBatchEnvelopeColumnarConversionAndDuplicateDelivery(t *testing.T) {
	columnar := &ColumnarBatch{RowCount: 1, Columns: [][]types.Datum{{types.NewIntDatum(9)}}}
	batch, err := NewColumnarBatchEnvelope("split-b", "102", "schema-b", columnar)
	require.NoError(t, err)
	require.NoError(t, batch.Deliver())
	require.ErrorIs(t, batch.Deliver(), ErrBatchAlreadyDelivered)
	rows, err := batch.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(9), rows[0][0].GetInt64())
}

func TestBatchEnvelopeRejectsInvalidPayload(t *testing.T) {
	_, err := NewColumnarBatchEnvelope("split", "1", "schema", nil)
	require.ErrorIs(t, err, ErrInvalidBatchPayload)
	_, err = NewRowBatchEnvelope("split", "1", "schema", [][]types.Datum{{}})
	require.NoError(t, err)
}
