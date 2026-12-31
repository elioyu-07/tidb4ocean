// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package core

import (
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	h "github.com/pingcap/tidb/pkg/util/hint"
	"github.com/stretchr/testify/require"
)

func TestMixedJoinExplainInfo(t *testing.T) {
	native := &PhysicalTableScan{Table: &model.TableInfo{}}
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}

	hash := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	hash.SetChildren(native, external)
	require.Equal(t, ", join-method:hash, build:left, probe:right, source-metrics:external-scan, rejected-alternatives:unrecorded, stale-statistics:true, external-cost:unknown:rows,bytes,ndv,row_width",
		mixedJoinExplainInfo(&hash.basePhysicalJoin, "hash", 0))

	index := &PhysicalIndexJoin{basePhysicalJoin: basePhysicalJoin{}}
	index.SetChildren(native, external)
	require.Equal(t, ", join-method:index, build:right, probe:left, source-metrics:external-scan, rejected-alternatives:unrecorded, stale-statistics:true, external-cost:unknown:rows,bytes,ndv,row_width",
		mixedJoinExplainInfo(&index.basePhysicalJoin, "index", 1))

	hash.RejectedAlternatives = []string{"index_join(stale_statistics)"}
	require.Contains(t, mixedJoinExplainInfo(&hash.basePhysicalJoin, "hash", 0), "rejected-alternatives:index_join(stale_statistics)")

	nativeOnly := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	nativeOnly.SetChildren(native, &PhysicalTableScan{Table: &model.TableInfo{}})
	require.Empty(t, mixedJoinExplainInfo(&nativeOnly.basePhysicalJoin, "hash", 0))
}

func TestExternalDynamicFilterExplainInfoIsRedactedAndStageAware(t *testing.T) {
	cases := []struct {
		name, representation, fallback string
		split, rowGroup, timedOut      bool
	}{
		{name: "exact", representation: "exact", split: true, rowGroup: true},
		{name: "range", representation: "range", split: true, rowGroup: false},
		{name: "summary", representation: "summary", split: false, rowGroup: true},
		{name: "unknown-timeout", representation: "unknown", fallback: "dynamic_filter_timeout", timedOut: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			info := externalDynamicFilterExplainInfo(&external.DynamicFilterDiagnostic{
				Representation: tc.representation, CollectionMode: "post_partitioned",
				TransitionReason: "exact_limit_exceeded", FallbackReason: tc.fallback,
				SplitEnumerationAccepted: tc.split, RowGroupAccepted: tc.rowGroup, TimedOut: tc.timedOut,
			})
			require.Contains(t, info, "dynamic-filter:representation="+tc.representation)
			require.Contains(t, info, "split-enumeration="+fmt.Sprint(tc.split))
			require.Contains(t, info, "row-group="+fmt.Sprint(tc.rowGroup))
			if tc.timedOut {
				require.Contains(t, info, "timeout=true")
			}
		})
	}
	info := externalDynamicFilterExplainInfo(&external.DynamicFilterDiagnostic{
		Representation: "range", CollectionMode: "post_partitioned",
		TransitionReason: "exact_limit_exceeded", FallbackReason: "",
		SplitEnumerationAccepted: true, RowGroupAccepted: false, TimedOut: false,
	})
	require.Contains(t, info, "dynamic-filter:representation=range")
	require.Contains(t, info, "mode=post_partitioned")
	require.Contains(t, info, "split-enumeration=true")
	require.Contains(t, info, "row-group=false")
	require.Contains(t, info, "transition=exact_limit_exceeded")
}

func TestPhysicalPlanHasExternalScanNested(t *testing.T) {
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	reader := &PhysicalTableReader{}
	reader.SetChildren(external)

	join := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	join.SetChildren(reader, &PhysicalTableScan{Table: &model.TableInfo{}})
	require.True(t, physicalPlanHasExternalScan(join))
}

func TestMixedJoinExplainInfoTracksStaleStatistics(t *testing.T) {
	left := &PhysicalTableScan{Table: &model.TableInfo{}}
	right := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	left.SetStats(&property.StatsInfo{StatsVersion: 1})
	right.SetStats(&property.StatsInfo{StatsVersion: 1})
	join := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	join.SetChildren(left, right)
	require.False(t, physicalPlanHasStaleStats(join))
	require.Contains(t, mixedJoinExplainInfo(&join.basePhysicalJoin, "hash", 0), "stale-statistics:false")

	right.SetStats(&property.StatsInfo{StatsVersion: statistics.PseudoVersion})
	require.True(t, physicalPlanHasStaleStats(join))
	require.Contains(t, mixedJoinExplainInfo(&join.basePhysicalJoin, "hash", 0), "stale-statistics:true")

	right.ExternalPlannerStats = &external.ExternalPlannerStats{
		Rows: 10000005, RowsKnown: true, Bytes: 22045578, BytesKnown: true,
		SnapshotID: "2937385032606762685", SchemaFingerprint: "schema-v1",
	}
	require.False(t, physicalPlanHasStaleStats(join), "pinned manifest rows make pseudo external stats trustworthy")
	require.Contains(t, mixedJoinExplainInfo(&join.basePhysicalJoin, "hash", 0), "stale-statistics:false")
}

func TestMixedJoinExplainInfoIncludesRecordedSourceMetrics(t *testing.T) {
	native := &PhysicalTableScan{Table: &model.TableInfo{ID: 1001}}
	externalTable := &PhysicalTableScan{Table: &model.TableInfo{ID: 1002, IsExternal: true}}
	external.SetScanDiagnostic(1002, external.ScanDiagnostic{Rows: 123, Bytes: 4567})
	join := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	join.SetStats(&property.StatsInfo{RowCount: 10})
	join.SetChildren(native, externalTable)

	info := mixedJoinExplainInfo(&join.basePhysicalJoin, "hash", 0)
	require.Contains(t, info, "join-est-rows:10")
	require.Contains(t, info, "source-rows:123, source-bytes:4567")

	externalTable.ExternalPlannerStats = &external.ExternalPlannerStats{
		Rows: 10000005, RowsKnown: true, Bytes: 22045578, BytesKnown: true,
		SnapshotID: "2937385032606762685", SchemaFingerprint: "schema-v1",
	}
	info = mixedJoinExplainInfo(&join.basePhysicalJoin, "hash", 0)
	require.Contains(t, info, "source-rows:10000005, source-bytes:22045578")
	require.NotContains(t, info, "source-rows:123")
}

func TestFilterStaleExternalIndexJoinCandidates(t *testing.T) {
	native := &PhysicalTableScan{Table: &model.TableInfo{}}
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	index := &PhysicalIndexJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 1}}
	index.SetChildren(native, external)
	require.Empty(t, filterStaleExternalIndexJoinCandidates([]base.PhysicalPlan{index}))

	key := &expression.Column{UniqueID: 13, RetType: types.NewFieldType(mysql.TypeLonglong)}
	external.SetSchema(expression.NewSchema(key))
	external.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 1})
	require.Len(t, filterStaleExternalIndexJoinCandidates([]base.PhysicalPlan{index}), 1)

	// The external scan may be the outer side (the shape produced by the
	// mixed TiKV-dimension/columnar-fact query). It must be filtered just like
	// an external lookup side when its statistics are stale.
	externalOuter := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	nativeInner := &PhysicalTableScan{Table: &model.TableInfo{}}
	outerIndex := &PhysicalIndexJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 1}}
	outerIndex.SetChildren(externalOuter, nativeInner)
	require.Empty(t, filterStaleExternalIndexJoinCandidates([]base.PhysicalPlan{outerIndex}))
}

func TestFilterStaleExternalIndexJoinCandidatesRecordsReason(t *testing.T) {
	native := &PhysicalTableScan{Table: &model.TableInfo{}}
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	index := &PhysicalIndexJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 1}}
	index.SetChildren(native, external)
	filtered, rejected := filterStaleExternalIndexJoinCandidatesWithReasons([]base.PhysicalPlan{index})
	require.Empty(t, filtered)
	require.Equal(t, []string{"index_join(stale_statistics)"}, rejected)

	// Multiple rejected candidates collapse into one stable reason so EXPLAIN
	// remains concise regardless of how many outer/inner paths were enumerated.
	filtered, rejected = filterStaleExternalIndexJoinCandidatesWithReasons([]base.PhysicalPlan{index, index})
	require.Empty(t, filtered)
	require.Equal(t, []string{"index_join(stale_statistics)"}, rejected)
}

func TestFilterUnsafeExternalIndexJoinCandidatesRecordsUnknownCost(t *testing.T) {
	native := &PhysicalTableScan{Table: &model.TableInfo{}}
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	index := &PhysicalIndexJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 1}}
	index.SetChildren(native, external)
	external.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100})
	filtered, rejected := filterUnsafeExternalIndexJoinCandidatesWithReasons([]base.PhysicalPlan{index})
	require.Empty(t, filtered)
	require.Equal(t, []string{"index_join(unknown_external_cost:row_width)"}, rejected)
}

func TestExternalJoinSafetyFilterGatePreservesHintsAndNativePlans(t *testing.T) {
	p := &logicalop.LogicalJoin{}
	p.SetChildren(
		&logicalop.DataSource{TableInfo: &model.TableInfo{IsExternal: true}},
		&logicalop.DataSource{TableInfo: &model.TableInfo{}},
	)
	external.SetLakeCapabilityEnabled(false)
	require.False(t, shouldFilterExternalIndexJoinCandidates(p))

	external.SetLakeCapabilityEnabled(true)
	require.True(t, shouldFilterExternalIndexJoinCandidates(p))
	p.PreferJoinType = h.PreferRightAsINLJInner
	require.False(t, shouldFilterExternalIndexJoinCandidates(p))

	external.SetLakeCapabilityEnabled(false)
	require.False(t, shouldFilterExternalIndexJoinCandidates(p), "native/Lake-disabled planning must keep original candidates")
}

func TestExternalScanStatsQualityTracksUnknownCostInputs(t *testing.T) {
	key := &expression.Column{UniqueID: 11, RetType: types.NewFieldType(mysql.TypeLonglong)}
	scan := &PhysicalTableScan{Table: &model.TableInfo{ID: 2001, IsExternal: true}}
	scan.SetSchema(expression.NewSchema(key))
	scan.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100, ColNDVs: map[int64]float64{key.UniqueID: 80}})
	external.SetScanDiagnostic(2001, external.ScanDiagnostic{Bytes: 4096})
	quality := externalScanStatsQuality(scan, []*expression.Column{key})
	require.True(t, quality.rowsKnown)
	require.True(t, quality.bytesKnown)
	require.True(t, quality.ndvKnown)
	require.True(t, quality.rowWidthKnown)
	require.Empty(t, quality.unknownReasons())

	scan.SetStats(&property.StatsInfo{StatsVersion: statistics.PseudoVersion})
	quality = externalScanStatsQuality(scan, []*expression.Column{key})
	require.Equal(t, []string{"rows", "ndv"}, quality.unknownReasons())

	// A scan with no schema cannot produce a trustworthy row-width estimate;
	// absent runtime diagnostics also leave source bytes unknown.
	missing := &PhysicalTableScan{Table: &model.TableInfo{ID: 2002, IsExternal: true}}
	missing.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100})
	quality = externalScanStatsQuality(missing, []*expression.Column{key})
	require.Equal(t, []string{"bytes", "ndv", "row_width"}, quality.unknownReasons())
}

func TestExternalScanStatsQualityUsesPinnedPlannerBytes(t *testing.T) {
	key := &expression.Column{UniqueID: 12, RetType: types.NewFieldType(mysql.TypeLonglong)}
	scan := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	scan.SetSchema(expression.NewSchema(key))
	scan.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100, ColNDVs: map[int64]float64{key.UniqueID: 80}})
	scan.ExternalPlannerStats = &external.ExternalPlannerStats{
		Rows: 100, RowsKnown: true, Bytes: 4096, BytesKnown: true,
		SnapshotID: "101", SchemaFingerprint: "schema-v1",
	}
	quality := externalScanStatsQuality(scan, []*expression.Column{key})
	require.True(t, quality.rowsKnown)
	require.True(t, quality.bytesKnown)
	require.True(t, quality.ndvKnown)
	require.True(t, quality.rowWidthKnown)
	require.Empty(t, quality.unknownReasons())
}

func TestMixedJoinExplainInfoOmitsUnknownCostForKnownExternalStats(t *testing.T) {
	key := &expression.Column{UniqueID: 13, RetType: types.NewFieldType(mysql.TypeLonglong)}
	native := &PhysicalTableScan{Table: &model.TableInfo{}}
	externalScan := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	native.SetSchema(expression.NewSchema(key.Clone().(*expression.Column)))
	externalScan.SetSchema(expression.NewSchema(key))
	for _, scan := range []*PhysicalTableScan{native, externalScan} {
		scan.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100, ColNDVs: map[int64]float64{key.UniqueID: 80}})
	}
	externalScan.ExternalPlannerStats = &external.ExternalPlannerStats{
		Rows: 100, RowsKnown: true, Bytes: 4096, BytesKnown: true,
		SnapshotID: "101", SchemaFingerprint: "schema-v1",
	}
	join := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	join.SetChildren(native, externalScan)
	info := mixedJoinExplainInfo(&join.basePhysicalJoin, "hash", 0)
	require.NotContains(t, info, "external-cost:unknown:")
}

func TestObservedExternalScanCostUsesRecordedPhases(t *testing.T) {
	scan := &PhysicalTableScan{Table: &model.TableInfo{ID: 3001, IsExternal: true}}
	external.SetScanDiagnostic(3001, external.ScanDiagnostic{
		Rows: 100, Bytes: 1000,
		PhaseTimings: map[string]time.Duration{
			"decode": 20 * time.Millisecond, "read": 40 * time.Millisecond,
			"manifest": 3 * time.Millisecond, "footer": 2 * time.Millisecond,
		},
	})
	cost, ok := observedExternalScanCost(scan)
	require.True(t, ok)
	require.Equal(t, float64(65*time.Millisecond), cost)
}

func TestSelectMemoryAwareHashJoinsKeepsBuildSideWithinQuota(t *testing.T) {
	left := &PhysicalTableScan{Table: &model.TableInfo{}}
	right := &PhysicalTableScan{Table: &model.TableInfo{}}
	key := &expression.Column{UniqueID: 31, RetType: types.NewFieldType(mysql.TypeLonglong)}
	left.SetSchema(expression.NewSchema(key))
	right.SetSchema(expression.NewSchema(key.Clone().(*expression.Column)))
	left.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 1000})
	right.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 10})

	largeBuild := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 0}}
	largeBuild.SetChildren(left, right)
	smallBuild := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 1}}
	smallBuild.SetChildren(left, right)

	selected := selectMemoryAwareHashJoins([]base.PhysicalPlan{largeBuild, smallBuild}, 1000)
	require.Len(t, selected, 1)
	require.Same(t, smallBuild, selected[0])
}

func TestSelectMemoryAwareHashJoinsPrefersNativeBuildForExternalProbe(t *testing.T) {
	externalBuild := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	nativeBuild := &PhysicalTableScan{Table: &model.TableInfo{}}
	key := &expression.Column{UniqueID: 41, RetType: types.NewFieldType(mysql.TypeLonglong)}
	externalBuild.SetSchema(expression.NewSchema(key))
	nativeBuild.SetSchema(expression.NewSchema(key.Clone().(*expression.Column)))
	externalBuild.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100})
	nativeBuild.SetStats(&property.StatsInfo{StatsVersion: 1, RowCount: 100})

	buildExternal := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 0}}
	buildExternal.SetChildren(externalBuild, nativeBuild)
	buildNative := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{InnerChildIdx: 1}}
	buildNative.SetChildren(externalBuild, nativeBuild)

	logical := &logicalop.LogicalJoin{}
	logical.SetChildren(&logicalop.DataSource{TableInfo: &model.TableInfo{IsExternal: true}}, &logicalop.DataSource{TableInfo: &model.TableInfo{}})
	require.Same(t, buildNative, preferNativeHashJoinBuildSide(logical, []base.PhysicalPlan{buildExternal, buildNative})[0])
}
