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
	if scan.Table.ID != 0 {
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
