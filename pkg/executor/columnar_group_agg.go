package executor

import (
	"context"
	"io"
	"slices"
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type columnarGroupAggSpec struct {
	groupInput  int
	sumInput    int
	firstInput  int
	countOutput int
	sumOutput   int
	firstOutput int
}

type columnarGroupAggKey struct {
	null  bool
	value int64
}

type columnarGroupAggState struct {
	count    int64
	sum      int64
	sumSeen  bool
	first    types.Datum
	firstSet bool
}

// ColumnarGroupAggExec is a deliberately narrow final aggregation fast path.
// ProjectionExec supplies filtered columnar batches and evaluates only the
// direct/modulo expressions needed by the group key and SUM argument. The
// existing HashAgg remains the fallback for every unsupported shape.
type ColumnarGroupAggExec struct {
	exec.BaseExecutorV2
	source    *ProjectionExec
	spec      columnarGroupAggSpec
	groups    map[columnarGroupAggKey]*columnarGroupAggState
	rows      []columnarGroupAggState
	keys      []columnarGroupAggKey
	inputRows int64
	cursor    int
	done      bool
}

func newColumnarGroupAggExec(vars *variable.SessionVars, schema *expression.Schema, id int, source *ProjectionExec, spec columnarGroupAggSpec) *ColumnarGroupAggExec {
	return &ColumnarGroupAggExec{
		BaseExecutorV2: exec.NewBaseExecutorV2(vars, schema, id, source),
		source:         source,
		spec:           spec,
	}
}

func (e *ColumnarGroupAggExec) Next(ctx context.Context, req *chunk.Chunk) error {
	req.GrowAndReset(e.MaxChunkSize())
	if !e.done {
		if err := e.aggregate(ctx); err != nil {
			return err
		}
		e.done = true
	}
	for e.cursor < len(e.rows) && !req.IsFull() {
		state := e.rows[e.cursor]
		values := make([]types.Datum, len(e.Schema().Columns))
		for i := range values {
			values[i] = types.NewDatum(nil)
		}
		values[e.spec.countOutput] = types.NewIntDatum(state.count)
		if state.sumSeen {
			values[e.spec.sumOutput] = types.NewDecimalDatum(types.NewDecFromInt(state.sum))
		}
		if state.firstSet {
			values[e.spec.firstOutput] = state.first
		}
		req.AppendRow(chunk.MutRowFromDatums(values).ToRow())
		e.cursor++
	}
	return nil
}

func (e *ColumnarGroupAggExec) aggregate(ctx context.Context) error {
	e.groups = make(map[columnarGroupAggKey]*columnarGroupAggState)
	for {
		batch, err := e.source.NextColumnar(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if batch == nil || batch.RowCount == 0 {
			if batch != nil {
				batch.Release()
			}
			continue
		}
		if groupVector, groupOK := e.source.ColumnarVectorForOutput(batch, e.spec.groupInput); groupOK {
			if sumVector, sumOK := e.source.ColumnarVectorForOutput(batch, e.spec.sumInput); sumOK {
				if firstVector, firstOK := e.source.ColumnarVectorForOutput(batch, e.spec.firstInput); firstOK {
					typedErr := e.aggregateTypedBatch(ctx, groupVector, sumVector, firstVector, batch.RowCount)
					if typedErr == nil {
						e.inputRows += int64(batch.RowCount)
						batch.Release()
						continue
					}
					// Unsupported typed arithmetic (for example Decimal/overflow)
					// falls through to the existing Datum path, which remains the
					// correctness fallback. Cancellation is not an optimization
					// fallback and must stop promptly.
					if ctx.Err() != nil {
						batch.Release()
						return ctx.Err()
					}
					e.groups = make(map[columnarGroupAggKey]*columnarGroupAggState)
				}
			}
		}
		groupValues, ok := e.source.ColumnarValuesForOutput(batch, e.spec.groupInput)
		if !ok {
			batch.Release()
			return errors.New("columnar group key expression is unsupported")
		}
		sumValues, ok := e.source.ColumnarValuesForOutput(batch, e.spec.sumInput)
		if !ok {
			batch.Release()
			return errors.New("columnar sum expression is unsupported")
		}
		firstValues, ok := e.source.ColumnarValuesForOutput(batch, e.spec.firstInput)
		if !ok {
			batch.Release()
			return errors.New("columnar first-row expression is unsupported")
		}
		if err := e.aggregateBatch(ctx, groupValues, sumValues, firstValues); err != nil {
			batch.Release()
			return err
		}
		batch.Release()
	}
	e.keys = make([]columnarGroupAggKey, 0, len(e.groups))
	for key := range e.groups {
		e.keys = append(e.keys, key)
	}
	slices.SortFunc(e.keys, func(a, b columnarGroupAggKey) int {
		if a.null != b.null {
			if a.null {
				return -1
			}
			return 1
		}
		if a.value < b.value {
			return -1
		}
		if a.value > b.value {
			return 1
		}
		return 0
	})
	e.rows = make([]columnarGroupAggState, 0, len(e.keys))
	for _, key := range e.keys {
		e.rows = append(e.rows, *e.groups[key])
	}
	e.source.AddColumnarAggregateDiagnostic(e.inputRows, int64(len(e.groups)))
	return nil
}

func (e *ColumnarGroupAggExec) aggregateTypedBatch(ctx context.Context, groupVector, sumVector, firstVector external.ColumnVector, rowCount int) error {
	if groupVector.Kind != external.ColumnVectorInt64 || sumVector.Kind != external.ColumnVectorInt64 || groupVector.Length < rowCount || sumVector.Length < rowCount || firstVector.Length < rowCount {
		return errors.New("typed columnar group aggregate requires int64 vectors")
	}
	groups, ok := groupVector.Values.([]int64)
	if !ok {
		return errors.New("typed group vector storage is unsupported")
	}
	sums, ok := sumVector.Values.([]int64)
	if !ok {
		return errors.New("typed sum vector storage is unsupported")
	}
	for row := 0; row < rowCount; row++ {
		if row&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		key := columnarGroupAggKey{null: groupVector.IsNullAt(row)}
		if !key.null {
			key.value = groups[row]
		}
		state := e.groups[key]
		if state == nil {
			state = &columnarGroupAggState{}
			e.groups[key] = state
		}
		state.count++
		if !state.firstSet {
			first, err := firstVector.ValueAt(row)
			if err != nil {
				return err
			}
			state.first = first
			state.firstSet = true
		}
		if !sumVector.IsNullAt(row) {
			if addInt64Overflow(state.sum, sums[row]) {
				return errors.New("typed columnar SUM overflow")
			}
			state.sum += sums[row]
			state.sumSeen = true
		}
	}
	return nil
}

func (e *ColumnarGroupAggExec) aggregateBatch(ctx context.Context, groupValues, sumValues, firstValues []types.Datum) error {
	e.inputRows += int64(len(groupValues))
	workers := 1
	if len(groupValues) >= 32768 {
		workers = 4
	}
	partitions := make([]map[columnarGroupAggKey]*columnarGroupAggState, workers)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		start := worker * len(groupValues) / workers
		end := (worker + 1) * len(groupValues) / workers
		partitions[worker] = make(map[columnarGroupAggKey]*columnarGroupAggState)
		wg.Add(1)
		go func(start, end, index int) {
			defer wg.Done()
			local := partitions[index]
			for row := start; row < end; row++ {
				if row&4095 == 0 && ctx.Err() != nil {
					return
				}
				groupValue := groupValues[row]
				key := columnarGroupAggKey{null: groupValue.IsNull()}
				if !key.null {
					key.value = groupValue.GetInt64()
				}
				state := local[key]
				if state == nil {
					state = &columnarGroupAggState{}
					local[key] = state
				}
				state.count++
				if !state.firstSet {
					state.first = firstValues[row]
					state.firstSet = true
				}
				if !sumValues[row].IsNull() {
					state.sum += sumValues[row].GetInt64()
					state.sumSeen = true
				}
			}
		}(start, end, worker)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, local := range partitions {
		for key, partial := range local {
			state := e.groups[key]
			if state == nil {
				copy := *partial
				e.groups[key] = &copy
				continue
			}
			state.count += partial.count
			state.sum += partial.sum
			state.sumSeen = state.sumSeen || partial.sumSeen
			if !state.firstSet && partial.firstSet {
				state.first = partial.first
				state.firstSet = true
			}
		}
	}
	return nil
}
