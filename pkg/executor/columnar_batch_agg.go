package executor

import (
	"fmt"
	"math"
	"strconv"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
)

// ColumnarAggregateSpec is the bounded initial aggregate vocabulary. It keeps
// expression identity explicit so a partial state cannot cross snapshots or
// merge with a different SQL shape.
type ColumnarAggregateSpec struct {
	Expression        string
	InputColumn       int
	GroupColumn       int
	CountStar         bool
	CountInput        bool
	Sum               bool
	SnapshotID        string
	SchemaFingerprint string
}

// PartialAggregateColumnarBatch performs COUNT/SUM/simple GROUP BY directly on
// typed vectors. Unsupported types and overflow return a classified fallback;
// no partial result is returned.
func PartialAggregateColumnarBatch(batch *external.ColumnarBatch, spec ColumnarAggregateSpec) (externalscan.BatchAggregateState, error) {
	if batch == nil {
		return externalscan.BatchAggregateState{}, fmt.Errorf("%w: nil batch", externalscan.ErrAggregateFallback)
	}
	if err := batch.Validate(); err != nil {
		return externalscan.BatchAggregateState{}, err
	}
	identity := externalscan.AggregateIdentity{Expression: spec.Expression, SnapshotID: spec.SnapshotID, SchemaFingerprint: spec.SchemaFingerprint}
	if err := identity.Validate(); err != nil {
		return externalscan.BatchAggregateState{}, err
	}
	if !spec.CountStar && !spec.CountInput && !spec.Sum {
		return externalscan.BatchAggregateState{}, fmt.Errorf("%w: aggregate operation is unsupported", externalscan.ErrAggregateFallback)
	}
	state := externalscan.BatchAggregateState{Identity: identity, InputColumn: spec.InputColumn, InputRows: int64(batch.RowCount), Partial: true, GroupCounts: make(map[string]int64), GroupSums: make(map[string]int64)}
	for row := 0; row < batch.RowCount; row++ {
		if spec.GroupColumn >= 0 {
			group, err := columnarDatumAt(batch, spec.GroupColumn, row)
			if err != nil {
				return externalscan.BatchAggregateState{}, fmt.Errorf("%w: group key: %v", externalscan.ErrAggregateFallback, err)
			}
			key := "<NULL>"
			if !group.IsNull() {
				key = strconv.Quote(fmt.Sprint(group.GetValue()))
			}
			state.GroupKey = append(state.GroupKey, key)
			state.GroupCounts[key]++
			if spec.Sum {
				value, err := columnarDatumAt(batch, spec.InputColumn, row)
				if err != nil {
					return externalscan.BatchAggregateState{}, fmt.Errorf("%w: sum input: %v", externalscan.ErrAggregateFallback, err)
				}
				if !value.IsNull() {
					sum, ok := int64AggregateValue(value)
					if !ok || addInt64Overflow(state.GroupSums[key], sum) {
						return externalscan.BatchAggregateState{}, fmt.Errorf("%w: SUM overflow or unsupported type", externalscan.ErrAggregateFallback)
					}
					state.GroupSums[key] += sum
				}
			}
			continue
		}
		if spec.CountStar {
			state.Count++
		}
		if spec.CountInput || spec.Sum {
			value, err := columnarDatumAt(batch, spec.InputColumn, row)
			if err != nil {
				return externalscan.BatchAggregateState{}, fmt.Errorf("%w: input: %v", externalscan.ErrAggregateFallback, err)
			}
			if !value.IsNull() {
				if spec.CountInput {
					state.Count++
				}
				if spec.Sum {
					sum, ok := int64AggregateValue(value)
					if !ok || addInt64Overflow(state.Sum, sum) {
						return externalscan.BatchAggregateState{}, fmt.Errorf("%w: SUM overflow or unsupported type", externalscan.ErrAggregateFallback)
					}
					state.Sum += sum
					state.SumSeen = true
				}
			}
		}
	}
	if err := state.Validate(); err != nil {
		return externalscan.BatchAggregateState{}, err
	}
	return state, nil
}

func columnarDatumAt(batch *external.ColumnarBatch, column, row int) (types.Datum, error) {
	if column < 0 {
		return types.Datum{}, fmt.Errorf("column %d is not available", column)
	}
	if len(batch.TypedColumns) > 0 {
		if column >= len(batch.TypedColumns) {
			return types.Datum{}, fmt.Errorf("column %d is not available", column)
		}
		return batch.TypedColumns[column].ValueAt(row)
	}
	if column >= len(batch.Columns) || row >= len(batch.Columns[column]) {
		return types.Datum{}, fmt.Errorf("column %d is not available", column)
	}
	return batch.Columns[column][row], nil
}

func int64AggregateValue(value types.Datum) (int64, bool) {
	switch value.Kind() {
	case types.KindInt64:
		return value.GetInt64(), true
	case types.KindUint64:
		v := value.GetUint64()
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

func addInt64Overflow(left, right int64) bool {
	if right > 0 && left > math.MaxInt64-right {
		return true
	}
	if right < 0 && left < math.MinInt64-right {
		return true
	}
	return false
}
