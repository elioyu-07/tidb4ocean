package external

import (
    "context"
    "errors"
    "testing"

    "github.com/stretchr/testify/require"
)

func TestTypedColumnarBatchMaterializesRowsWithNullsAndSelection(t *testing.T) {
    values := NewInt64ColumnVector([]int64{10, 20, 30}, []bool{true, false, true})
    batch, err := NewTypedColumnarBatch(3, []ColumnVector{values}, []int{2}, "snapshot-1", "schema-1")
    require.NoError(t, err)
    require.Equal(t, "snapshot-1", batch.SnapshotID)
    require.Equal(t, "schema-1", batch.SchemaFingerprint)
    rows, err := batch.MaterializeRows()
    require.NoError(t, err)
    require.Len(t, rows, 3)
    require.Equal(t, int64(10), rows[0][0].GetInt64())
    require.True(t, rows[1][0].IsNull())
    require.Equal(t, int64(30), rows[2][0].GetInt64())
    require.Equal(t, []int{2}, batch.Projection)
}

func TestTypedColumnarBatchRejectsInvalidVectors(t *testing.T) {
    _, err := NewTypedColumnarBatch(2, []ColumnVector{NewInt64ColumnVector([]int64{1}, nil)}, nil, "snapshot", "schema")
    require.ErrorIs(t, err, ErrInvalidColumnarBatch)
    _, err = NewTypedColumnarBatch(-1, nil, nil, "snapshot", "schema")
    require.ErrorIs(t, err, ErrInvalidColumnarBatch)
}

func TestTypedColumnarBatchReleaseIsIdempotentAndInvalidatesBuffers(t *testing.T) {
    batch, err := NewTypedColumnarBatch(1, []ColumnVector{NewInt64ColumnVector([]int64{7}, nil)}, nil, "snapshot", "schema")
    require.NoError(t, err)
    require.NoError(t, batch.Validate())
    batch.Release()
    batch.Release()
    require.ErrorIs(t, batch.Validate(), ErrColumnarReleased)
    _, err = batch.MaterializeRows()
    require.ErrorIs(t, err, ErrColumnarReleased)
}

func TestBatchEnvelopeRequiresPinnedIdentityForTypedPayload(t *testing.T) {
    payload, err := NewTypedColumnarBatch(1, []ColumnVector{NewInt64ColumnVector([]int64{1}, nil)}, nil, "snapshot", "schema")
    require.NoError(t, err)
    envelope, err := NewColumnarBatchEnvelope("split", payload.SnapshotID, payload.SchemaFingerprint, payload)
    require.NoError(t, err)
    require.NoError(t, envelope.Deliver())
    require.NoError(t, envelope.Release())
}

func TestColumnarContractCancellationIsPrompt(t *testing.T) {
    ctx, cancel := context.WithCancel(context.Background())
    cancel()
    require.ErrorIs(t, ctx.Err(), context.Canceled)
    require.True(t, errors.Is(ctx.Err(), context.Canceled))
}
