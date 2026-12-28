package parquet

import (
	"errors"
	"fmt"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
)

var ErrColumnarFilterUnsupported = errors.New("columnar filter requires fallback")

// FilterColumnarBatch evaluates connector-safe predicates over only the typed
// filter columns. It never builds row objects and records an ordered selection
// on the input batch. Unsupported expressions return a classified fallback
// error so the caller can retain the complete batch.
func FilterColumnarBatch(batch *external.ColumnarBatch, predicates []MetadataPredicate, batchID string) (externalscan.SelectionVector, error) {
	if batch == nil {
		return externalscan.SelectionVector{}, fmt.Errorf("%w: nil batch", ErrColumnarFilterUnsupported)
	}
	if err := batch.Validate(); err != nil {
		return externalscan.SelectionVector{}, err
	}
	if batchID == "" {
		batchID = "columnar-batch"
	}
	snapshotID := batch.SnapshotID
	if snapshotID == "" {
		snapshotID = "unbound"
	}
	selection := make([]int, 0, batch.RowCount)
	candidates := batch.Selection
	if len(candidates) == 0 {
		candidates = make([]int, batch.RowCount)
		for row := range candidates {
			candidates[row] = row
		}
	}
	for _, row := range candidates {
		keep := true
		for _, predicate := range predicates {
			value, err := columnarPredicateValue(batch, predicate.Column, row)
			if err != nil {
				return externalscan.SelectionVector{}, err
			}
			matched, supported := matchColumnarPredicate(value, predicate)
			if !supported {
				return externalscan.SelectionVector{}, fmt.Errorf("%w: %s", ErrColumnarFilterUnsupported, predicate.Operation)
			}
			if !matched {
				keep = false
				break
			}
		}
		if keep {
			selection = append(selection, row)
		}
	}
	if err := batch.SetSelection(selection); err != nil {
		return externalscan.SelectionVector{}, err
	}
	result := externalscan.SelectionVector{BatchID: batchID, SnapshotID: snapshotID, RowCount: batch.RowCount, Positions: selection}
	if err := result.Validate(); err != nil {
		return externalscan.SelectionVector{}, err
	}
	return result, nil
}

func columnarPredicateValue(batch *external.ColumnarBatch, column, row int) (types.Datum, error) {
	if column < 0 {
		return types.Datum{}, fmt.Errorf("%w: negative filter column", ErrColumnarFilterUnsupported)
	}
	if len(batch.TypedColumns) > 0 {
		if column >= len(batch.TypedColumns) {
			return types.Datum{}, fmt.Errorf("%w: filter column %d is not projected", ErrColumnarFilterUnsupported, column)
		}
		return batch.TypedColumns[column].ValueAt(row)
	}
	if column >= len(batch.Columns) || row >= len(batch.Columns[column]) {
		return types.Datum{}, fmt.Errorf("%w: filter column %d is not projected", ErrColumnarFilterUnsupported, column)
	}
	return batch.Columns[column][row], nil
}

func matchColumnarPredicate(value types.Datum, predicate MetadataPredicate) (bool, bool) {
	if predicate.Operation == PredicateIsNull {
		return value.IsNull(), true
	}
	if predicate.Operation == PredicateIsNotNull {
		return !value.IsNull(), true
	}
	// SQL three-valued logic: NULL in a comparison is UNKNOWN and therefore is
	// not retained by a WHERE predicate.
	if value.IsNull() {
		return false, true
	}
	actual := value.GetValue()
	switch predicate.Operation {
	case PredicateEqual:
		return compareMetadataValues(actual, predicate.Value) == 0, true
	case PredicateNotEqual:
		comparison := compareMetadataValues(actual, predicate.Value)
		if comparison == minCmpUnknown {
			return false, false
		}
		return comparison != 0, true
	case PredicateLess:
		comparison := compareMetadataValues(actual, predicate.Value)
		if comparison == minCmpUnknown {
			return false, false
		}
		return comparison < 0, true
	case PredicateLessEqual:
		comparison := compareMetadataValues(actual, predicate.Value)
		if comparison == minCmpUnknown {
			return false, false
		}
		return comparison <= 0, true
	case PredicateGreater:
		comparison := compareMetadataValues(actual, predicate.Value)
		if comparison == minCmpUnknown {
			return false, false
		}
		return comparison > 0, true
	case PredicateGreaterEqual:
		comparison := compareMetadataValues(actual, predicate.Value)
		if comparison == minCmpUnknown {
			return false, false
		}
		return comparison >= 0, true
	case PredicateIn:
		switch values := predicate.Value.(type) {
		case []int64:
			for _, candidate := range values {
				if compareMetadataValues(actual, candidate) == 0 {
					return true, true
				}
			}
			return false, true
		case []any:
			for _, candidate := range values {
				if compareMetadataValues(actual, candidate) == 0 {
					return true, true
				}
			}
			return false, true
		default:
			return false, false
		}
	case PredicateRange:
		ranges, ok := predicate.Value.([]external.DynamicFilterInterval)
		if !ok {
			return false, false
		}
		for _, interval := range ranges {
			lower := compareMetadataValues(actual, interval.Min)
			upper := compareMetadataValues(actual, interval.Max)
			if lower != minCmpUnknown && upper != minCmpUnknown && lower >= 0 && upper <= 0 {
				return true, true
			}
		}
		return false, true
	default:
		return false, false
	}
}
