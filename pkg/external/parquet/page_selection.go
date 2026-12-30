// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"fmt"
	"sort"

	"github.com/pingcap/tidb/pkg/external"
)

// SelectPageRanges translates validated page bounds/offsets into safe remote
// ranges. A page with unknown metadata remains selected but is reported as
// uncertain. The caller may use the returned ranges with a page-aware decoder;
// the existing row-group decoder remains the correctness fallback.
func SelectPageRanges(group RowGroupMetadata, predicates []MetadataPredicate, snapshotID string) ([]PageReadRange, []IndexPruningDecision, error) {
	if len(predicates) == 0 {
		return nil, nil, nil
	}
	var columnPredicates = make(map[int][]MetadataPredicate)
	for _, predicate := range predicates {
		columnPredicates[predicate.Column] = append(columnPredicates[predicate.Column], predicate)
	}
	var ranges []PageReadRange
	var decisions []IndexPruningDecision
	for columnOrdinal, pages := range group.Columns {
		if len(pages.Pages) == 0 {
			continue
		}
		predicatesForColumn := columnPredicates[columnOrdinal]
		if len(predicatesForColumn) == 0 {
			continue
		}
		for pageOrdinal, page := range pages.Pages {
			decision := IndexPruningDecision{Source: "page_index", Decision: "selected", UnitKind: "page", UnitOrdinal: pageOrdinal, PredicateKind: predicateKind(predicatesForColumn), SnapshotID: snapshotID}
			mayMatch := true
			uncertain := false
			for _, predicate := range predicatesForColumn {
				match, known := pageMayMatchPredicate(page, predicate)
				if !known {
					uncertain = true
					continue
				}
				if !match {
					mayMatch = false
					decision.Decision = "pruned"
					decision.Reason = "page bounds exclude predicate"
					break
				}
			}
			if !mayMatch {
				decisions = append(decisions, decision)
				continue
			}
			if uncertain || page.CompressedOffset < 0 || page.CompressedSize <= 0 {
				decision.Decision = "uncertain"
				decision.Reason = "page bounds or offsets unavailable"
				decisions = append(decisions, decision)
				continue
			}
			rowEnd := group.NumRows
			if pageOrdinal+1 < len(pages.Pages) && pages.Pages[pageOrdinal+1].FirstRow > page.FirstRow {
				rowEnd = pages.Pages[pageOrdinal+1].FirstRow
			}
			ranges = append(ranges, PageReadRange{Offset: page.CompressedOffset, Length: page.CompressedSize, RowStart: page.FirstRow, RowEnd: rowEnd, RowGroup: group.Index, ColumnOrdinal: columnOrdinal, Ownership: PageRangeOwnershipQueued, SnapshotID: snapshotID})
			decision.Reason = "page bounds may match"
			decisions = append(decisions, decision)
		}
	}
	sort.SliceStable(ranges, func(i, j int) bool {
		if ranges[i].ColumnOrdinal != ranges[j].ColumnOrdinal {
			return ranges[i].ColumnOrdinal < ranges[j].ColumnOrdinal
		}
		return ranges[i].Offset < ranges[j].Offset
	})
	return coalescePageReadRanges(ranges), decisions, nil
}

func predicateKind(predicates []MetadataPredicate) string {
	if len(predicates) == 0 {
		return "unknown"
	}
	switch predicates[0].Operation {
	case PredicateEqual:
		return "equality"
	case PredicateIn:
		return "in"
	case PredicateRange:
		return "range"
	case PredicateIsNull, PredicateIsNotNull:
		return "null"
	default:
		return "unknown"
	}
}

func coalescePageReadRanges(ranges []PageReadRange) []PageReadRange {
	if len(ranges) < 2 {
		return ranges
	}
	result := make([]PageReadRange, 0, len(ranges))
	for _, current := range ranges {
		if len(result) == 0 {
			result = append(result, current)
			continue
		}
		last := &result[len(result)-1]
		if last.ColumnOrdinal == current.ColumnOrdinal && last.SnapshotID == current.SnapshotID && last.Offset+last.Length == current.Offset && last.RowEnd <= current.RowStart {
			last.Length += current.Length
			last.RowEnd = current.RowEnd
			continue
		}
		result = append(result, current)
	}
	return result
}

func pageMayMatchPredicate(page PageMetadata, predicate MetadataPredicate) (match bool, known bool) {
	if page.NullOnly {
		switch predicate.Operation {
		case PredicateIsNull:
			return true, true
		case PredicateIsNotNull:
			return false, true
		default:
			return false, false
		}
	}
	if !page.HasMinMax {
		return false, false
	}
	if boundsOrder := compareMetadataValues(page.Min, page.Max); boundsOrder == minCmpUnknown || boundsOrder > 0 {
		return false, false
	}
	mayMatch := func(value any) bool {
		minCmp := compareMetadataValues(value, page.Min)
		maxCmp := compareMetadataValues(value, page.Max)
		return minCmp != minCmpUnknown && maxCmp != minCmpUnknown && minCmp >= 0 && maxCmp <= 0
	}
	switch predicate.Operation {
	case PredicateEqual:
		return mayMatch(predicate.Value), true
	case PredicateIn:
		values, ok := predicate.Value.([]int64)
		if !ok || len(values) == 0 {
			return false, false
		}
		for _, value := range values {
			if mayMatch(value) {
				return true, true
			}
		}
		return false, true
	case PredicateRange:
		ranges, ok := predicate.Value.([]external.DynamicFilterInterval)
		if !ok || len(ranges) == 0 {
			return false, false
		}
		for _, candidate := range ranges {
			minCmp := compareMetadataValues(page.Max, candidate.Min)
			maxCmp := compareMetadataValues(page.Min, candidate.Max)
			if minCmp == minCmpUnknown || maxCmp == minCmpUnknown {
				return false, false
			}
			if minCmp >= 0 && maxCmp <= 0 {
				return true, true
			}
		}
		return false, true
	case PredicateLess:
		cmp := compareMetadataValues(page.Min, predicate.Value)
		return cmp != minCmpUnknown && cmp < 0, cmp != minCmpUnknown
	case PredicateLessEqual:
		cmp := compareMetadataValues(page.Min, predicate.Value)
		return cmp != minCmpUnknown && cmp <= 0, cmp != minCmpUnknown
	case PredicateGreater:
		cmp := compareMetadataValues(page.Max, predicate.Value)
		return cmp != minCmpUnknown && cmp > 0, cmp != minCmpUnknown
	case PredicateGreaterEqual:
		cmp := compareMetadataValues(page.Max, predicate.Value)
		return cmp != minCmpUnknown && cmp >= 0, cmp != minCmpUnknown
	case PredicateNotEqual:
		minCmp := compareMetadataValues(page.Min, predicate.Value)
		maxCmp := compareMetadataValues(page.Max, predicate.Value)
		if minCmp == minCmpUnknown || maxCmp == minCmpUnknown {
			return false, false
		}
		return !(minCmp == 0 && maxCmp == 0), true
	default:
		return false, false
	}
}

func validatePageReadRange(r PageReadRange, objectSize int64) error {
	if err := validatePageRangeOwnership(r.Ownership); err != nil {
		return err
	}
	if r.Offset < 0 || r.Length <= 0 || r.Offset > objectSize || r.Length > objectSize-r.Offset {
		return fmt.Errorf("invalid page read range offset=%d length=%d size=%d", r.Offset, r.Length, objectSize)
	}
	if r.RowStart < 0 || r.RowEnd < r.RowStart {
		return fmt.Errorf("invalid page read rows %d..%d", r.RowStart, r.RowEnd)
	}
	return nil
}
