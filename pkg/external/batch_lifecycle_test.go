package external_test

import (
	"context"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestBatchEnvelopeReleaseIsSafeWhenCancellationRacesEOF(t *testing.T) {
	batch, err := external.NewRowBatchEnvelope("split", "101", "schema", [][]types.Datum{{types.NewIntDatum(1)}})
	require.NoError(t, err)
	require.NoError(t, batch.Deliver())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ctx.Err() != nil {
				_ = batch.Release()
			}
		}()
	}
	wg.Wait()
	require.Equal(t, external.BatchStateReleased, batch.State())
}

func TestBatchEnvelopeRetryRequiresFreshOwner(t *testing.T) {
	first, err := external.NewRowBatchEnvelope("split", "101", "schema", [][]types.Datum{{types.NewIntDatum(1)}})
	require.NoError(t, err)
	require.NoError(t, first.Deliver())
	require.NoError(t, first.Release())
	second, err := external.NewRowBatchEnvelope("split", "101", "schema", [][]types.Datum{{types.NewIntDatum(2)}})
	require.NoError(t, err)
	require.NoError(t, second.Deliver())
	rows, err := second.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(2), rows[0][0].GetInt64())
}
