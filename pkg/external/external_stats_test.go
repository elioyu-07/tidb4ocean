package external

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExternalPlannerStatsRequirePinnedKnownFacts(t *testing.T) {
	stats := ExternalPlannerStats{Rows: 10, RowsKnown: true, Bytes: 100, BytesKnown: true, FilesSelected: 2, FilesPruned: 1, SnapshotID: "10", SchemaFingerprint: "schema"}
	require.NoError(t, stats.Validate())
	require.Empty(t, stats.UnknownCostReasons())
	stats.RowsKnown = false
	require.Contains(t, stats.UnknownCostReasons(), "rows")
}
