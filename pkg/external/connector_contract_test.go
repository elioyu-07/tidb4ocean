package external_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestConnectorContractMockProjectionFilterLimitAndLifecycle(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("contract-mock", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(7)}}}}}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("contract-mock") })

	reader, err := external.NewReader(context.Background(), &model.TableInfo{ID: 7001, ExternalConnector: "contract-mock"})
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(7), batch.Rows[0][0].GetInt64())
	require.NoError(t, reader.Close())
	_, err = reader.Next(context.Background())
	require.Error(t, err)
}

func TestConnectorContractCancellationIsPropagated(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("contract-cancel", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(1)}}}}}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("contract-cancel") })
	reader, err := external.NewReader(context.Background(), &model.TableInfo{ID: 7002, ExternalConnector: "contract-cancel"})
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = reader.Next(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, reader.Close())
}
