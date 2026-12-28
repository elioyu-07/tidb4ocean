package scan

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnarResourceBudgetReleasesRemotePermitsAcrossRepeatedRuns(t *testing.T) {
	budget := NewBudgetPair(Limits{RemoteRequests: 1, Bytes: 1024}, Limits{RemoteRequests: 1, Bytes: 1024})
	for run := 0; run < 100; run++ {
		release, err := budget.Acquire(context.Background(), ResourceRemoteRequests, 1)
		require.NoError(t, err)
		release()
		require.Equal(t, int64(0), budget.Used(ResourceRemoteRequests))
	}
}
