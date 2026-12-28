package external_test

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/external/scan"
	"github.com/stretchr/testify/require"
)

func testDynamicFilterSnapshot() *scan.PinnedSnapshotContext {
	return &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot-1",
		ManifestList:      "manifest-1",
	}
}

func TestDynamicFilterCollectorExactDomain(t *testing.T) {
	collector, err := external.NewDynamicFilterCollector("id", external.DynamicFilterBudget{
		Mode: external.DynamicFilterPrePartitioned, MaxDistinctValues: 3,
		MaxSerializedBytes: 24, MaxRangeRows: 100, MaxRanges: 4,
		MaxSummaryBytes: 64, WaitTimeout: time.Second,
	}, testDynamicFilterSnapshot())
	require.NoError(t, err)
	collector.Add(3)
	collector.Add(1)
	collector.Add(3)
	collector.AddNull()
	decision, err := collector.Decision()
	require.NoError(t, err)
	require.Equal(t, external.DynamicFilterExact, decision.Domain.Representation)
	require.Equal(t, []int64{1, 3}, decision.Domain.Values)
	require.Equal(t, 1, decision.Domain.NullCount)
	require.Equal(t, external.DynamicFilterPrePartitioned, decision.Domain.CollectionMode)
}

func TestDynamicFilterCollectorTransitionsToRangeOnCountOrBytes(t *testing.T) {
	for _, name := range []string{"count", "bytes"} {
		t.Run(name, func(t *testing.T) {
			budget := external.DynamicFilterBudget{Mode: external.DynamicFilterPostPartitioned,
				MaxDistinctValues: 2, MaxSerializedBytes: 16, MaxRangeRows: 10,
				MaxRanges: 4, WaitTimeout: time.Second}
			if name == "bytes" {
				budget.MaxDistinctValues = 10
				budget.MaxSerializedBytes = 8
			}
			collector, err := external.NewDynamicFilterCollector("id", budget, testDynamicFilterSnapshot())
			require.NoError(t, err)
			collector.Add(10)
			collector.Add(20)
			collector.Add(30)
			decision, err := collector.Decision()
			require.NoError(t, err)
			require.Equal(t, external.DynamicFilterRange, decision.Domain.Representation)
			require.Equal(t, []external.DynamicFilterInterval{{Min: 10, Max: 30}}, decision.Domain.Ranges)
			require.Equal(t, "exact_limit_exceeded", decision.TransitionReason)
		})
	}
}

func TestDynamicFilterCollectorRangeRowsFallback(t *testing.T) {
	collector, err := external.NewDynamicFilterCollector("id", external.DynamicFilterBudget{
		Mode: external.DynamicFilterPrePartitioned, MaxDistinctValues: 1,
		MaxSerializedBytes: 8, MaxRangeRows: 2, MaxRanges: 2,
		WaitTimeout: time.Second,
	}, testDynamicFilterSnapshot())
	require.NoError(t, err)
	collector.Add(1)
	collector.Add(2)
	collector.Add(3)
	decision, err := collector.Decision()
	require.NoError(t, err)
	require.Equal(t, external.DynamicFilterUnknown, decision.Domain.Representation)
	require.Equal(t, external.FallbackDynamicFilterRangeRows, decision.FallbackReason)
}

func TestCompactDynamicFilterRangesCreatesSuperset(t *testing.T) {
	ranges, ok := external.CompactDynamicFilterRanges([]external.DynamicFilterInterval{{Min: 10, Max: 20}, {Min: 21, Max: 30}, {Min: 40, Max: 50}}, 3)
	require.True(t, ok)
	require.Equal(t, []external.DynamicFilterInterval{{Min: 10, Max: 30}, {Min: 40, Max: 50}}, ranges)
	_, ok = external.CompactDynamicFilterRanges([]external.DynamicFilterInterval{{Min: 1, Max: 2}, {Min: 4, Max: 5}, {Min: 7, Max: 8}}, 2)
	require.False(t, ok)
}

func TestDynamicFilterBudgetRejectsUnboundedLimits(t *testing.T) {
	_, err := external.NewDynamicFilterCollector("id", external.DynamicFilterBudget{
		Mode: external.DynamicFilterPrePartitioned, MaxDistinctValues: 0,
		MaxSerializedBytes: 8, MaxRangeRows: 1, MaxRanges: 1,
	}, testDynamicFilterSnapshot())
	require.Error(t, err)
}

func TestDynamicFilterDomainRejectsPayloadOverBudget(t *testing.T) {
	domain := external.DynamicFilterDomain{
		Representation: external.DynamicFilterExact, Column: "id", Values: []int64{1, 2, 3}, SerializedBytes: 24,
		CollectionMode:  external.DynamicFilterPrePartitioned,
		Budget:          external.DynamicFilterBudget{Mode: external.DynamicFilterPrePartitioned, MaxDistinctValues: 2, MaxSerializedBytes: 16, MaxRangeRows: 10, MaxRanges: 1},
		SnapshotContext: testDynamicFilterSnapshot(),
	}
	require.Error(t, domain.Validate())
}

func TestDynamicFilterNegotiationPinsDomainAndCapability(t *testing.T) {
	collector, err := external.NewDynamicFilterCollector("id", external.DefaultDynamicFilterBudget(external.DynamicFilterPrePartitioned), testDynamicFilterSnapshot())
	require.NoError(t, err)
	collector.Add(1)
	decision, err := collector.Decision()
	require.NoError(t, err)
	negotiated := external.Negotiate(external.CapabilitySet{Bits: external.CapabilityDynamicFilterDomain}, external.PushdownRequest{
		DynamicFilter: &decision.Domain, SnapshotContext: testDynamicFilterSnapshot(),
	})
	require.False(t, negotiated.DynamicFilterAccepted, "pointer identity must pin one snapshot context")
	require.Contains(t, negotiated.FallbackReasons, external.FallbackSnapshotInvalid)

	negotiated = external.Negotiate(external.CapabilitySet{Bits: external.CapabilityDynamicFilterDomain}, external.PushdownRequest{
		DynamicFilter: &decision.Domain, SnapshotContext: decision.Domain.SnapshotContext,
	})
	require.True(t, negotiated.DynamicFilterAccepted)
	require.Same(t, &decision.Domain, negotiated.DynamicFilterDomain)
}

func TestAwaitDynamicFilterTimesOutConservatively(t *testing.T) {
	decision, timedOut, err := external.AwaitDynamicFilter(context.Background(), make(chan external.DynamicFilterDecision), time.Millisecond)
	require.NoError(t, err)
	require.True(t, timedOut)
	require.True(t, decision.TimedOut)
	require.Equal(t, external.FallbackDynamicFilterTimeout, decision.FallbackReason)
}

func TestAwaitDynamicFilterHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, timedOut, err := external.AwaitDynamicFilter(ctx, make(chan external.DynamicFilterDecision), time.Second)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, timedOut)
}

func TestDynamicFilterNegotiationFailsClosedForUnknownDomain(t *testing.T) {
	unknown := &external.DynamicFilterDomain{
		Representation: external.DynamicFilterUnknown, Column: "id",
		CollectionMode: external.DynamicFilterPrePartitioned, SnapshotContext: testDynamicFilterSnapshot(),
	}
	negotiated := external.Negotiate(external.CapabilitySet{Bits: external.CapabilityDynamicFilterDomain}, external.PushdownRequest{
		DynamicFilter: unknown, SnapshotContext: unknown.SnapshotContext,
	})
	require.False(t, negotiated.DynamicFilterAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackDynamicFilterUnsupported)
}

func TestDynamicFilterCollectorFallsBackForIneffectiveRange(t *testing.T) {
	collector, err := external.NewDynamicFilterCollector("id", external.DynamicFilterBudget{
		Mode: external.DynamicFilterPostPartitioned, MaxDistinctValues: 1,
		MaxSerializedBytes: 8, MaxRangeRows: 100, MaxRanges: 1, WaitTimeout: time.Second,
	}, testDynamicFilterSnapshot())
	require.NoError(t, err)
	collector.Add(1)
	collector.Add(1_000_000_000)
	decision, err := collector.Decision()
	require.NoError(t, err)
	require.Equal(t, external.DynamicFilterUnknown, decision.Domain.Representation)
	require.Equal(t, external.FallbackDynamicFilterRangeTooBroad, decision.FallbackReason)
}

func TestDynamicFilterNegotiationTracksSplitAndRowGroupStagesIndependently(t *testing.T) {
	collector, err := external.NewDynamicFilterCollector("id", external.DefaultDynamicFilterBudget(external.DynamicFilterPrePartitioned), testDynamicFilterSnapshot())
	require.NoError(t, err)
	collector.Add(1)
	decision, err := collector.Decision()
	require.NoError(t, err)
	negotiated := external.Negotiate(external.CapabilitySet{Bits: external.CapabilityDynamicFilterDomain | external.CapabilityDynamicFilterSplitEnumeration}, external.PushdownRequest{
		DynamicFilter: &decision.Domain, SnapshotContext: decision.Domain.SnapshotContext,
	})
	require.True(t, negotiated.DynamicFilterAccepted)
	require.True(t, negotiated.DynamicFilterSplitAccepted)
	require.False(t, negotiated.DynamicFilterRowGroupAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackDynamicFilterRowGroupUnsupported)
}
