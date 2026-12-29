// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestCapabilityNegotiationLeavesUnsupportedFilterResidual(t *testing.T) {
	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityProjection | external.CapabilityLimit},
		external.PushdownRequest{Projection: []int{1}, Filter: "id = 1", Limit: 10},
	)
	require.Equal(t, []int{1}, negotiated.Projection)
	require.Zero(t, negotiated.Limit)
	require.False(t, negotiated.LimitAccepted)
	require.Equal(t, "", negotiated.Filter)
	require.Equal(t, "id = 1", negotiated.ResidualFilter)
}

func TestCapabilityNegotiationPreservesPinnedSnapshotContext(t *testing.T) {
	snapshot := &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"ns"}, Table: "table"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot",
		ManifestList:      "manifest",
	}
	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityProjection | external.CapabilityFilter},
		external.PushdownRequest{Projection: []int{1}, Filter: "id = 1", SnapshotContext: snapshot},
	)
	require.Same(t, snapshot, negotiated.SnapshotContext)
	require.Equal(t, "id = 1", negotiated.AcceptedFilter)
	require.Empty(t, negotiated.ResidualFilter)
}

func TestCapabilityNegotiationRetainsUnsupportedConjunctAsResidual(t *testing.T) {
	negotiated := external.Negotiate(
		external.CapabilitySet{
			Bits:             external.CapabilityFilter,
			FilterOperations: []external.FilterOperation{external.FilterEqual},
		},
		external.PushdownRequest{Filter: "id = 1 AND score > 10"},
	)
	require.Equal(t, "id = 1", negotiated.AcceptedFilter)
	require.Equal(t, "score > 10", negotiated.ResidualFilter)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackPartialFilter)
}

func TestCapabilityNegotiationRejectsUnsupportedDisjunctionAsCompleteResidual(t *testing.T) {
	negotiated := external.Negotiate(
		external.CapabilitySet{
			Bits:             external.CapabilityFilter,
			FilterOperations: []external.FilterOperation{external.FilterEqual},
		},
		external.PushdownRequest{Filter: "id = 1 OR id = 2"},
	)
	require.Empty(t, negotiated.AcceptedFilter)
	require.Equal(t, "id = 1 OR id = 2", negotiated.ResidualFilter)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackUnsupportedFilter)
}

func TestCapabilitySetMetadataPruningOperationsAreExplicit(t *testing.T) {
	capabilities := external.CapabilitySet{
		Bits:            external.CapabilityMetadataPruning,
		MetadataPruning: []external.MetadataOperation{external.MetadataPartition, external.MetadataMinMax},
	}
	require.True(t, capabilities.SupportsMetadataOperation(external.MetadataPartition))
	require.True(t, capabilities.SupportsMetadataOperation(external.MetadataMinMax))
	require.False(t, capabilities.SupportsMetadataOperation(external.MetadataBloom))
}

func TestCapabilityNegotiationKeepsUnsafePredicateFormsResidual(t *testing.T) {
	capabilities := external.CapabilitySet{
		Bits:             external.CapabilityFilter,
		FilterOperations: []external.FilterOperation{external.FilterEqual, external.FilterIsNull},
	}
	for _, filter := range []string{"CAST(id AS CHAR) = '1'", "name COLLATE utf8mb4_bin = 'a'", "unsupported_fn(id) = 1"} {
		negotiated := external.Negotiate(capabilities, external.PushdownRequest{Filter: filter})
		require.Empty(t, negotiated.AcceptedFilter, filter)
		require.Equal(t, filter, negotiated.ResidualFilter)
	}
	negotiated := external.Negotiate(capabilities, external.PushdownRequest{Filter: "deleted_at IS NULL"})
	require.Equal(t, "deleted_at IS NULL", negotiated.AcceptedFilter)
}

func TestCapabilityNegotiationNormalizesPlannerComparisonText(t *testing.T) {
	capabilities := external.CapabilitySet{
		Bits:             external.CapabilityFilter,
		FilterOperations: []external.FilterOperation{external.FilterGreaterEqual},
	}
	negotiated := external.Negotiate(capabilities, external.PushdownRequest{Filter: "[ge(analytics.orders.id, 50000)]"})
	require.Equal(t, "analytics.orders.id >= 50000", negotiated.AcceptedFilter)
	require.Empty(t, negotiated.ResidualFilter)
}

func TestCapabilityNegotiationAcceptsPureMetadataRowCount(t *testing.T) {
	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityRowCount},
		external.PushdownRequest{RowCount: true},
	)
	require.True(t, negotiated.RowCountRequested)
	require.True(t, negotiated.RowCountAccepted)
}

func TestCapabilityNegotiationRejectsMetadataRowCountWithFilter(t *testing.T) {
	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityRowCount | external.CapabilityFilter},
		external.PushdownRequest{RowCount: true, Filter: "id >= 10"},
	)
	require.True(t, negotiated.RowCountRequested)
	require.False(t, negotiated.RowCountAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackRowCountUnavailable)
}

func TestJoinKeyCollectionNegotiationDeduplicatesAndPinsSnapshot(t *testing.T) {
	snapshot := &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"ns"}, Table: "table"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot",
		ManifestList:      "manifest",
	}
	keySet := external.NewJoinKeySet([]int64{3, 1, 3, 2}, 1, snapshot)
	require.Equal(t, []int64{1, 2, 3}, keySet.Values)
	require.Equal(t, 3, keySet.DistinctCount)
	require.Equal(t, 24, keySet.Bytes)

	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityJoinKeyCollection},
		external.PushdownRequest{JoinKeySet: &keySet, JoinKeyColumn: "id", SnapshotContext: snapshot},
	)
	require.True(t, negotiated.JoinKeySetAccepted)
	empty := external.NewJoinKeySet(nil, 0, snapshot)
	negotiated = external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityJoinKeyCollection},
		external.PushdownRequest{JoinKeySet: &empty, JoinKeyColumn: "id", SnapshotContext: snapshot},
	)
	require.True(t, negotiated.JoinKeySetAccepted)
}

func TestJoinKeyCollectionNegotiationFallsBackDeterministically(t *testing.T) {
	context := &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"ns"}, Table: "table"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot",
		ManifestList:      "manifest",
	}
	unsupported := external.NewJoinKeySet([]int64{1}, 0, context)
	negotiated := external.Negotiate(external.CapabilitySet{}, external.PushdownRequest{JoinKeySet: &unsupported, SnapshotContext: context})
	require.False(t, negotiated.JoinKeySetAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackJoinKeyUnsupported)

	overSized := external.NewJoinKeySet([]int64{1}, 0, context)
	overSized.Bytes = external.MaxJoinKeySetBytes + 1
	negotiated = external.Negotiate(external.CapabilitySet{Bits: external.CapabilityJoinKeyCollection}, external.PushdownRequest{JoinKeySet: &overSized, JoinKeyColumn: "id", SnapshotContext: context})
	require.False(t, negotiated.JoinKeySetAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackJoinKeyTooManyBytes)

	otherContext := *context
	negotiated = external.Negotiate(external.CapabilitySet{Bits: external.CapabilityJoinKeyCollection}, external.PushdownRequest{JoinKeySet: &unsupported, JoinKeyColumn: "id", SnapshotContext: &otherContext})
	require.False(t, negotiated.JoinKeySetAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackSnapshotInvalid)
}

func TestJoinKeyCollectionRequiresColumnBinding(t *testing.T) {
	context := &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"ns"}, Table: "table"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot",
		ManifestList:      "manifest",
	}
	keySet := external.NewJoinKeySet([]int64{1}, 0, context)
	negotiated := external.Negotiate(external.CapabilitySet{Bits: external.CapabilityJoinKeyCollection}, external.PushdownRequest{
		JoinKeySet: &keySet, SnapshotContext: context,
	})
	require.False(t, negotiated.JoinKeySetAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackJoinKeyColumn)
}

func TestJoinKeyPushdownThresholdRequiresRowsAndBytesHalfReduction(t *testing.T) {
	require.True(t, external.JoinKeyPushdownMeetsThreshold(1000, 10000, 500, 5000))
	require.True(t, external.JoinKeyPushdownMeetsThreshold(1000, 10000, 0, 0))
	require.False(t, external.JoinKeyPushdownMeetsThreshold(1000, 10000, 501, 5000))
	require.False(t, external.JoinKeyPushdownMeetsThreshold(1000, 10000, 500, 5001))
	require.False(t, external.JoinKeyPushdownMeetsThreshold(0, 10000, 0, 0))
}

func TestJoinKeyCollectionNegotiationHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	snapshot := &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"ns"}, Table: "table"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot",
		ManifestList:      "manifest",
	}
	keySet := external.NewJoinKeySet([]int64{1}, 0, snapshot)
	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityJoinKeyCollection},
		external.PushdownRequest{Context: ctx, JoinKeySet: &keySet, SnapshotContext: snapshot},
	)
	require.False(t, negotiated.JoinKeySetAccepted)
	require.Contains(t, negotiated.FallbackReasons, external.FallbackCancelled)
}

func TestNewJoinKeySetFromDatumsExtractsNullsAndRejectsUnsupportedTypes(t *testing.T) {
	snapshot := &scan.PinnedSnapshotContext{
		SourceIdentity:    scan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"ns"}, Table: "table"},
		VirtualObjectID:   1,
		SchemaFingerprint: "schema",
		SnapshotID:        "snapshot",
		ManifestList:      "manifest",
	}
	keySet, err := external.NewJoinKeySetFromDatums(types.MakeDatums(int64(3), nil, uint64(1), int64(3)), snapshot)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 3}, keySet.Values)
	require.Equal(t, 1, keySet.NullCount)

	_, err = external.NewJoinKeySetFromDatums(types.MakeDatums("3"), snapshot)
	require.Error(t, err)
}

func TestExternalLimitRequiresUnfilteredScan(t *testing.T) {
	caps := external.CapabilitySet{
		Bits:             external.CapabilityFilter | external.CapabilityLimit,
		FilterOperations: []external.FilterOperation{external.FilterEqual},
	}
	plain := external.Negotiate(caps, external.PushdownRequest{Limit: 7})
	require.True(t, plain.LimitAccepted)
	require.Equal(t, int64(7), plain.AcceptedLimit)
	require.Equal(t, plain.AcceptedLimit, plain.Limit)

	for _, req := range []external.PushdownRequest{
		{Filter: "id = 99"},
		{Filter: "id = 99 AND f(id)"},
		{JoinKeySet: &external.JoinKeySet{}},
		{DynamicFilter: &external.DynamicFilterDomain{}},
	} {
		req.Limit = 7
		got := external.Negotiate(caps, req)
		if req.Filter != "" {
			require.Equal(t, "id = 99", got.AcceptedFilter)
		}
		require.False(t, got.LimitAccepted)
		require.Zero(t, got.AcceptedLimit)
		require.Zero(t, got.Limit)
		require.Contains(t, got.FallbackReasons, external.FallbackLimitUnsupported)
	}
}
