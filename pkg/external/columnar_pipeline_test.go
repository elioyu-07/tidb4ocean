package external

import (
	"context"
	"testing"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestParallelBatchConsumerPreservesColumnarBatch(t *testing.T) {
	results := make(chan ExternalBatch, 1)
	consumer := parallelBatchConsumer{results: results}
	columnar := &ColumnarBatch{
		RowCount: 1,
		Columns:  [][]types.Datum{{types.NewIntDatum(42)}},
		Bytes:    8,
	}
	require.NoError(t, consumer.Consume(context.Background(), externalscan.ExternalBatch{
		SplitID: "split", SnapshotID: "snapshot", Rows: columnar, Bytes: columnar.Bytes,
	}))
	got := <-results
	require.Same(t, columnar, got.Columnar)
	require.Nil(t, got.Rows)
	require.Equal(t, int64(8), got.Bytes)
}
