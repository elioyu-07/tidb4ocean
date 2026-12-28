package iceberg

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/stretchr/testify/require"
)

func dynamicFilterSnapshot() *externalscan.PinnedSnapshotContext {
	return &externalscan.PinnedSnapshotContext{
		SourceIdentity:  externalscan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"},
		VirtualObjectID: 1, SchemaFingerprint: "schema", SnapshotID: "snapshot", ManifestList: "manifest",
	}
}

func TestPruneTasksByDynamicFilterRetainsUnknownBounds(t *testing.T) {
	domain := external.DynamicFilterDomain{
		Representation: external.DynamicFilterRange,
		Column:         "id", Ranges: []external.DynamicFilterInterval{{Min: 100, Max: 199}},
		CollectionMode: external.DynamicFilterPrePartitioned, SnapshotContext: dynamicFilterSnapshot(),
	}
	tasks := []ScanTask{
		{LowerBounds: map[string]any{"id": int64(0)}, UpperBounds: map[string]any{"id": int64(99)}},
		{LowerBounds: map[string]any{"id": int64(100)}, UpperBounds: map[string]any{"id": int64(199)}},
		{LowerBounds: map[string]any{}, UpperBounds: map[string]any{}},
	}
	selected := pruneTasksByDynamicFilter(tasks, domain)
	require.Len(t, selected, 2)
	require.Equal(t, tasks[1], selected[0])
	require.Equal(t, tasks[2], selected[1])
}

func TestPruneTasksByDynamicFilterRejectsOutOfRangeFile(t *testing.T) {
	domain := external.DynamicFilterDomain{
		Representation: external.DynamicFilterRange, Column: "id",
		Ranges:         []external.DynamicFilterInterval{{Min: 100, Max: 199}},
		CollectionMode: external.DynamicFilterPrePartitioned, SnapshotContext: dynamicFilterSnapshot(),
	}
	tasks := []ScanTask{{LowerBounds: map[string]any{"id": int64(0)}, UpperBounds: map[string]any{"id": int64(99)}}}
	require.Empty(t, pruneTasksByDynamicFilter(tasks, domain))
}
