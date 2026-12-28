// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package core

import (
	"math"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/statistics"
)

// externalStatsQuality tracks the independent inputs needed by mixed-join
// costing. A missing runtime byte diagnostic is not converted to zero: bytes
// are unknown until the source actually reports them.
type externalStatsQuality struct {
	rowsKnown     bool
	bytesKnown    bool
	ndvKnown      bool
	rowWidthKnown bool
}

func (q externalStatsQuality) unknownReasons() []string {
	reasons := make([]string, 0, 4)
	if !q.rowsKnown {
		reasons = append(reasons, "rows")
	}
	if !q.bytesKnown {
		reasons = append(reasons, "bytes")
	}
	if !q.ndvKnown {
		reasons = append(reasons, "ndv")
	}
	if !q.rowWidthKnown {
		reasons = append(reasons, "row_width")
	}
	return reasons
}

func externalScanStatsQuality(scan *PhysicalTableScan, joinKeys []*expression.Column) externalStatsQuality {
	if scan == nil || scan.Table == nil || !scan.Table.IsExternal {
		return externalStatsQuality{rowsKnown: true, bytesKnown: true, ndvKnown: true, rowWidthKnown: true}
	}
	stats := scan.StatsInfo()
	quality := externalStatsQuality{}
	if stats != nil && stats.StatsVersion != 0 && stats.StatsVersion != statistics.PseudoVersion &&
		!math.IsNaN(stats.RowCount) && !math.IsInf(stats.RowCount, 0) && stats.RowCount >= 0 {
		quality.rowsKnown = true
	}
	if stats != nil && len(joinKeys) == 0 {
		quality.ndvKnown = true
	} else if stats != nil {
		quality.ndvKnown = true
		for _, key := range joinKeys {
			ndv, ok := stats.ColNDVs[key.UniqueID]
			if !ok || ndv <= 0 || math.IsNaN(ndv) || math.IsInf(ndv, 0) {
				quality.ndvKnown = false
				break
			}
		}
	}
	if stats != nil && scan.Schema() != nil && len(scan.Schema().Columns) > 0 {
		quality.rowWidthKnown = getAvgRowSize(stats, scan.Schema().Columns) > 0
	}
	// Manifest/file-size facts are available at statement start for
	// Catalog-native Iceberg scans. Prefer that pinned planner envelope so a
	// plan does not remain byte-unknown until after its first execution;
	// retain the runtime diagnostic fallback for legacy providers.
	if scan.ExternalPlannerStats != nil && scan.ExternalPlannerStats.BytesKnown {
		quality.bytesKnown = true
	} else if scan.Table.ID != 0 {
		if diagnostic, ok := external.LastScanDiagnostic(scan.Table.ID); ok {
			quality.bytesKnown = diagnostic.Bytes >= 0
		}
	}
	return quality
}

func externalJoinUnknownCostReasons(join *basePhysicalJoin) []string {
	if join == nil || len(join.Children()) < 2 {
		return nil
	}
	reasons := make(map[string]struct{}, 4)
	for side, child := range join.Children() {
		if !physicalPlanHasExternalScan(child) {
			continue
		}
		keys := join.LeftJoinKeys
		if side == 1 {
			keys = join.RightJoinKeys
		}
		for _, scan := range collectExternalScans(child) {
			for _, reason := range externalScanStatsQuality(scan, keys).unknownReasons() {
				reasons[reason] = struct{}{}
			}
		}
	}
	ordered := []string{"rows", "bytes", "ndv", "row_width"}
	result := make([]string, 0, len(reasons))
	for _, reason := range ordered {
		if _, ok := reasons[reason]; ok {
			result = append(result, reason)
		}
	}
	return result
}

// externalJoinPlanningUnknownCostReasons excludes source bytes because bytes
// are normally learned only after the first scan. Rows, NDV and row width are
// available at planning time and are the minimum inputs needed to compare an
// index lookup plan with a bounded HashJoin.
func externalJoinPlanningUnknownCostReasons(plan base.PhysicalPlan) []string {
	var join *basePhysicalJoin
	switch candidate := plan.(type) {
	case *PhysicalIndexJoin:
		join = &candidate.basePhysicalJoin
	case *PhysicalIndexHashJoin:
		join = &candidate.basePhysicalJoin
	case *PhysicalIndexMergeJoin:
		join = &candidate.basePhysicalJoin
	case *PhysicalHashJoin:
		join = &candidate.basePhysicalJoin
	}
	unknown := externalJoinUnknownCostReasons(join)
	if len(unknown) == 0 {
		return nil
	}
	filtered := unknown[:0]
	for _, reason := range unknown {
		if reason != "bytes" {
			filtered = append(filtered, reason)
		}
	}
	return filtered
}

func collectExternalScans(plan base.PhysicalPlan) []*PhysicalTableScan {
	if plan == nil {
		return nil
	}
	seen := make(map[*PhysicalTableScan]struct{})
	var scans []*PhysicalTableScan
	var visit func(base.PhysicalPlan)
	visit = func(current base.PhysicalPlan) {
		if current == nil {
			return
		}
		if scan, ok := current.(*PhysicalTableScan); ok {
			if scan.Table != nil && scan.Table.IsExternal {
				if _, exists := seen[scan]; !exists {
					seen[scan] = struct{}{}
					scans = append(scans, scan)
				}
			}
		}
		if reader, ok := current.(*PhysicalTableReader); ok {
			for _, child := range reader.TablePlans {
				visit(child)
			}
		}
		if reader, ok := current.(*PhysicalIndexReader); ok {
			for _, child := range reader.IndexPlans {
				visit(child)
			}
		}
		for _, child := range current.Children() {
			visit(child)
		}
	}
	visit(plan)
	return scans
}

// physicalPlanExternalScanHasStaleStats reports freshness only for external
// scans.  Mixed joins commonly pair an external scan with a native scan whose
// stats are intentionally absent in a planner unit test (or unavailable while
// bootstrapping); that must not make the external-safety gate reject the plan
// for the wrong reason.
func physicalPlanExternalScanHasStaleStats(plan base.PhysicalPlan) bool {
	for _, scan := range collectExternalScans(plan) {
		stats := scan.StatsInfo()
		if stats == nil || stats.StatsVersion == statistics.PseudoVersion {
			return true
		}
	}
	return false
}

// logicalJoinPlanningUnknownExternalCostReasons mirrors the physical safety
// check for the planning phase where an IndexJoin's outer child has not yet
// been attached to the physical candidate. It intentionally ignores source
// bytes (which are learned at runtime) but requires rows, NDV and row width.
func logicalJoinPlanningUnknownExternalCostReasons(join *logicalop.LogicalJoin) []string {
	if join == nil || len(join.Children()) < 2 {
		return nil
	}
	leftKeys, rightKeys, _, _ := join.GetJoinKeys()
	seen := make(map[string]struct{}, 4)
	for side, child := range join.Children() {
		keys := leftKeys
		if side == 1 {
			keys = rightKeys
		}
		for _, ds := range collectLogicalExternalDataSources(child) {
			scan := &PhysicalTableScan{Table: ds.TableInfo}
			scan.SetSchema(ds.Schema())
			scan.SetStats(ds.StatsInfo())
			for _, reason := range externalScanStatsQuality(scan, keys).unknownReasons() {
				if reason != "bytes" {
					seen[reason] = struct{}{}
				}
			}
		}
	}
	ordered := []string{"rows", "ndv", "row_width"}
	result := make([]string, 0, len(seen))
	for _, reason := range ordered {
		if _, ok := seen[reason]; ok {
			result = append(result, reason)
		}
	}
	return result
}

func collectLogicalExternalDataSources(plan base.LogicalPlan) []*logicalop.DataSource {
	if plan == nil {
		return nil
	}
	var result []*logicalop.DataSource
	var visit func(base.LogicalPlan)
	visit = func(current base.LogicalPlan) {
		if current == nil {
			return
		}
		if ds, ok := current.(*logicalop.DataSource); ok {
			if ds.TableInfo != nil && ds.TableInfo.IsExternal {
				result = append(result, ds)
			}
		}
		for _, child := range current.Children() {
			visit(child)
		}
	}
	visit(plan)
	return result
}
