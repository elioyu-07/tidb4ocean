package executor

import (
	"context"
	"io"
	"sort"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// columnarHashJoinExec is the narrow P2 bridge for an inner integer equi-join
// where the external relation is the left/probe side and the native relation
// is the right/build side. The build side is materialized once; the external
// probe remains columnar until matched rows are emitted. Unsupported join
// shapes continue through the regular HashJoin executor.
type columnarHashJoinExec struct {
	exec.BaseExecutorV2
	probe      exec.Executor
	build      exec.Executor
	probeKey   int
	buildKey   int
	probeCols  []*expression.Column
	buildTypes []*types.FieldType
	outputSrc  []int
	memQuota   int64
	buildBytes int64

	initialized bool
	buildRows   map[int64][][]types.Datum

	batch       *external.ColumnarBatch
	probeValues [][]types.Datum
	probeRow    int
	matches     [][]types.Datum
	matchIndex  int
	done        bool
}

func newColumnarHashJoinExec(
	vars *variable.SessionVars,
	schema *expression.Schema,
	id int,
	probe, build exec.Executor,
	probeKey, buildKey int,
) *columnarHashJoinExec {
	return &columnarHashJoinExec{
		BaseExecutorV2: exec.NewBaseExecutorV2(vars, schema, id, probe, build),
		probe:          probe,
		build:          build,
		probeKey:       probeKey,
		buildKey:       buildKey,
		probeCols:      probe.Schema().Columns,
		buildTypes:     build.RetFieldTypes(),
		memQuota:       vars.MemQuotaQuery,
		outputSrc:      columnarJoinOutputSources(schema, probe.Schema(), build.Schema()),
	}
}

// outputSrc uses positive values for left/probe columns (index+1) and
// negative values for right/build columns (-index-1), preserving projection
// pruning in the physical join schema instead of blindly concatenating both
// child schemas.
func columnarJoinOutputSources(schema, left, right *expression.Schema) []int {
	leftByID := make(map[int64]int, len(left.Columns))
	rightByID := make(map[int64]int, len(right.Columns))
	for i, column := range left.Columns {
		leftByID[column.UniqueID] = i
	}
	for i, column := range right.Columns {
		rightByID[column.UniqueID] = i
	}
	sources := make([]int, len(schema.Columns))
	for i, column := range schema.Columns {
		if index, ok := leftByID[column.UniqueID]; ok {
			sources[i] = index + 1
		} else if index, ok := rightByID[column.UniqueID]; ok {
			sources[i] = -index - 1
		}
	}
	return sources
}

func (e *columnarHashJoinExec) Open(ctx context.Context) error {
	e.initialized = false
	e.done = false
	e.batch = nil
	e.probeValues = nil
	e.probeRow = 0
	e.matches = nil
	e.matchIndex = 0
	e.buildRows = nil
	e.buildBytes = 0
	return e.BaseExecutorV2.Open(ctx)
}

func (e *columnarHashJoinExec) Close() error {
	if e.batch != nil {
		e.batch.Release()
		e.batch = nil
	}
	return e.BaseExecutorV2.Close()
}

func (e *columnarHashJoinExec) Next(ctx context.Context, req *chunk.Chunk) error {
	req.GrowAndReset(e.MaxChunkSize())
	if e.done {
		return nil
	}
	if !e.initialized {
		if err := e.buildHashTable(ctx); err != nil {
			return err
		}
		e.initialized = true
	}
	for !req.IsFull() {
		if e.matchIndex < len(e.matches) {
			buildRow := e.matches[e.matchIndex]
			joined := make([]types.Datum, len(e.outputSrc))
			for output, source := range e.outputSrc {
				if source > 0 && source-1 < len(e.probeValues) {
					joined[output] = e.probeValues[source-1][e.probeRow]
				} else if source < 0 && -source-1 < len(buildRow) {
					joined[output] = buildRow[-source-1]
				}
			}
			req.AppendRow(chunk.MutRowFromDatums(joined).ToRow())
			e.matchIndex++
			continue
		}
		if e.probeValues != nil {
			e.probeRow++
			e.matches = nil
			e.matchIndex = 0
			if e.probeRow < e.batch.RowCount {
				e.setMatchesForCurrentProbeRow()
				continue
			}
			e.batch.Release()
			e.batch = nil
			e.probeValues = nil
			e.probeRow = 0
		}
		batch, err := e.nextProbeBatch(ctx)
		if err == io.EOF {
			e.done = true
			return nil
		}
		if err != nil {
			return err
		}
		e.batch = batch
		e.probeValues, err = e.materializeProbeColumns(batch)
		if err != nil {
			batch.Release()
			e.batch = nil
			return err
		}
		e.probeRow = 0
		e.setMatchesForCurrentProbeRow()
	}
	return nil
}

func (e *columnarHashJoinExec) buildHashTable(ctx context.Context) error {
	e.buildRows = make(map[int64][][]types.Datum)
	keys := make([]int64, 0)
	seen := make(map[int64]struct{})
	for {
		chk := e.build.NewChunk()
		if err := exec.Next(ctx, e.build, chk); err != nil {
			return err
		}
		if chk.NumRows() == 0 {
			break
		}
		for rowIdx := 0; rowIdx < chk.NumRows(); rowIdx++ {
			row := chk.GetRow(rowIdx)
			key := row.GetDatum(e.buildKey, e.buildTypes[e.buildKey])
			if key.IsNull() {
				continue
			}
			value := key.GetInt64()
			values := append([]types.Datum(nil), row.GetDatumRow(e.buildTypes)...)
			if e.memQuota > 0 {
				var rowBytes int64
				for _, datum := range values {
					rowBytes += datum.EstimatedMemUsage()
				}
				if e.buildBytes+rowBytes > e.memQuota {
					return errors.New("columnar hash join build exceeds tidb_mem_quota_query")
				}
				e.buildBytes += rowBytes
			}
			e.buildRows[value] = append(e.buildRows[value], values)
			if _, ok := seen[value]; !ok {
				seen[value] = struct{}{}
				keys = append(keys, value)
			}
		}
	}
	// Keep collection requests deterministic for diagnostics and connector
	// cache keys. The reader may reject an oversized set and fall back safely.
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if setter, ok := e.probe.(interface{ SetJoinKeyCollection(int, []int64) error }); ok && len(keys) > 0 {
		if err := setter.SetJoinKeyCollection(e.probeKey, keys); err != nil {
			return err
		}
	}
	return nil
}

func (e *columnarHashJoinExec) nextProbeBatch(ctx context.Context) (*external.ColumnarBatch, error) {
	reader, ok := e.probe.(interface {
		NextColumnar(context.Context) (*external.ColumnarBatch, error)
	})
	if !ok {
		return nil, errors.New("columnar hash join probe does not support columnar batches")
	}
	return reader.NextColumnar(ctx)
}

func (e *columnarHashJoinExec) materializeProbeColumns(batch *external.ColumnarBatch) ([][]types.Datum, error) {
	reader, ok := e.probe.(interface {
		ColumnarSourceColumn(*external.ColumnarBatch, *expression.Column) ([]types.Datum, bool)
	})
	if !ok {
		return nil, errors.New("columnar hash join probe has no source-column mapper")
	}
	columns := make([][]types.Datum, len(e.probeCols))
	for i, column := range e.probeCols {
		values, ok := reader.ColumnarSourceColumn(batch, column)
		if !ok || len(values) < batch.RowCount {
			return nil, errors.Errorf("columnar hash join probe column %d is unavailable", i)
		}
		columns[i] = values[:batch.RowCount]
	}
	return columns, nil
}

func (e *columnarHashJoinExec) setMatchesForCurrentProbeRow() {
	if e.batch == nil || e.probeRow >= e.batch.RowCount || e.probeKey < 0 || e.probeKey >= len(e.probeValues) {
		e.matches = nil
		return
	}
	key := e.probeValues[e.probeKey][e.probeRow]
	if key.IsNull() {
		e.matches = nil
		return
	}
	e.matches = e.buildRows[key.GetInt64()]
}
