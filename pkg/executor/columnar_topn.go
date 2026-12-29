package executor

import (
	"container/heap"
	"context"
	"io"
	"sort"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

const maxColumnarTopNRows = 1_000_000

// A Projection also implements NextColumnar over native row inputs. Only
// opt in for an external scan, optionally through a single column mapping.
// Computed expressions must run in TiDB's regular projection before sorting.
func canUseColumnarTopN(plan *plannercore.PhysicalTopN, child exec.Executor) bool {
	switch input := child.(type) {
	case *ExternalTableReaderExec:
	case *ProjectionExec:
		if _, ok := input.Children(0).(*ExternalTableReaderExec); !ok {
			return false
		}
		for _, expr := range input.exprs {
			if _, ok := expr.(*expression.Column); !ok {
				return false
			}
		}
	default:
		return false
	}
	if len(plan.ByItems) != 1 || plan.PrefixCol != nil ||
		plan.Offset > maxColumnarTopNRows || plan.Count > maxColumnarTopNRows-plan.Offset {
		return false
	}
	col, ok := plan.ByItems[0].Expr.(*expression.Column)
	return ok && col.RetType != nil && col.RetType.EvalType() == types.ETInt &&
		mysql.HasNotNullFlag(col.RetType.GetFlag()) && !mysql.HasUnsignedFlag(col.RetType.GetFlag()) &&
		plan.Schema().Contains(col)
}

type columnarTopNRow struct {
	key int64
	seq uint64
	row []types.Datum
}

type columnarTopNHeap struct {
	rows []*columnarTopNRow
	desc bool
}

func (h columnarTopNHeap) Len() int { return len(h.rows) }
func (h columnarTopNHeap) Less(i, j int) bool {
	// The heap root is the worst retained row: largest for ASC, smallest for
	// DESC. It is evicted when a better candidate arrives.
	if h.rows[i].key != h.rows[j].key {
		if h.desc {
			return h.rows[i].key < h.rows[j].key
		}
		return h.rows[i].key > h.rows[j].key
	}
	return h.rows[i].seq > h.rows[j].seq
}
func (h columnarTopNHeap) Swap(i, j int) { h.rows[i], h.rows[j] = h.rows[j], h.rows[i] }
func (h *columnarTopNHeap) Push(x any)   { h.rows = append(h.rows, x.(*columnarTopNRow)) }
func (h *columnarTopNHeap) Pop() any {
	old := h.rows
	n := len(old)
	x := old[n-1]
	h.rows = old[:n-1]
	return x
}

// ColumnarTopNExec keeps only offset+count rows while consuming columnar
// batches. It is intentionally limited to one integer order expression; all
// unsupported orderings use the existing spill-aware row TopN executor.
type ColumnarTopNExec struct {
	exec.BaseExecutorV2
	child    exec.Executor
	by       *util.ByItems
	offset   uint64
	count    uint64
	memQuota int64

	initialized bool
	rows        []*columnarTopNRow
	cursor      int
}

func newColumnarTopNExec(vars *variable.SessionVars, schema *expression.Schema, id int, child exec.Executor, by *util.ByItems, offset, count uint64) *ColumnarTopNExec {
	return &ColumnarTopNExec{
		BaseExecutorV2: exec.NewBaseExecutorV2(vars, schema, id, child),
		child:          child,
		by:             by,
		offset:         offset,
		count:          count,
		memQuota:       vars.MemQuotaQuery,
	}
}

func (e *ColumnarTopNExec) Next(ctx context.Context, req *chunk.Chunk) error {
	req.GrowAndReset(e.MaxChunkSize())
	if !e.initialized {
		if err := e.collect(ctx); err != nil {
			return err
		}
		e.initialized = true
	}
	for e.cursor < len(e.rows) && !req.IsFull() {
		req.AppendRow(chunk.MutRowFromDatums(e.rows[e.cursor].row).ToRow())
		e.cursor++
	}
	return nil
}

func (e *ColumnarTopNExec) collect(ctx context.Context) error {
	if e.count == 0 {
		return nil
	}
	reader, ok := e.child.(interface {
		NextColumnar(context.Context) (*external.ColumnarBatch, error)
	})
	if !ok {
		return errors.New("columnar topn child does not support columnar batches")
	}
	orderColumn, ok := e.by.Expr.(*expression.Column)
	if !ok {
		return errors.New("columnar topn order expression is unsupported")
	}
	limit := e.offset + e.count
	if limit < e.offset || limit > maxColumnarTopNRows {
		return errors.New("columnar topn limit exceeds bounded bridge")
	}
	h := &columnarTopNHeap{desc: e.by.Desc}
	heap.Init(h)
	var seq uint64
	for {
		batch, err := reader.NextColumnar(ctx)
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
		columns, err := columnarValuesForExecutor(e.child, batch, e.Schema())
		if err != nil {
			batch.Release()
			return err
		}
		orderIndex := -1
		for index, column := range e.Schema().Columns {
			if column.UniqueID == orderColumn.UniqueID {
				orderIndex = index
				break
			}
		}
		if orderIndex < 0 || orderIndex >= len(columns) {
			batch.Release()
			return errors.New("columnar topn order column is unavailable")
		}
		for row := 0; row < batch.RowCount; row++ {
			if row&4095 == 0 {
				if err := ctx.Err(); err != nil {
					batch.Release()
					return err
				}
			}
			key := columns[orderIndex][row]
			if key.IsNull() {
				continue
			}
			candidate := &columnarTopNRow{key: key.GetInt64(), seq: seq, row: make([]types.Datum, len(columns))}
			seq++
			var candidateBytes int64
			for column := range columns {
				candidate.row[column] = columns[column][row]
				candidateBytes += candidate.row[column].EstimatedMemUsage()
			}
			if e.memQuota > 0 && candidateBytes > e.memQuota {
				batch.Release()
				return errors.New("columnar topn row exceeds tidb_mem_quota_query")
			}
			if uint64(h.Len()) < limit {
				heap.Push(h, candidate)
			} else if h.Len() > 0 {
				worst := h.rows[0]
				better := candidate.key < worst.key
				if e.by.Desc {
					better = candidate.key > worst.key
				}
				if better {
					heap.Pop(h)
					heap.Push(h, candidate)
				}
			}
		}
		batch.Release()
	}
	e.rows = append([]*columnarTopNRow(nil), h.rows...)
	sort.SliceStable(e.rows, func(i, j int) bool {
		if e.rows[i].key == e.rows[j].key {
			return e.rows[i].seq < e.rows[j].seq
		}
		if e.by.Desc {
			return e.rows[i].key > e.rows[j].key
		}
		return e.rows[i].key < e.rows[j].key
	})
	start := min(int(e.offset), len(e.rows))
	end := min(start+int(e.count), len(e.rows))
	e.rows = e.rows[start:end]
	return nil
}

func columnarValuesForExecutor(child exec.Executor, batch *external.ColumnarBatch, schema *expression.Schema) ([][]types.Datum, error) {
	if projection, ok := child.(*ProjectionExec); ok {
		values := make([][]types.Datum, len(schema.Columns))
		for output, target := range schema.Columns {
			source := -1
			for index, projected := range projection.Schema().Columns {
				if projected.UniqueID == target.UniqueID {
					source = index
					break
				}
			}
			if source < 0 {
				return nil, errors.Errorf("columnar topn projection column %d is unavailable", output)
			}
			columnValues, ok := projection.ColumnarValuesForOutput(batch, source)
			if !ok {
				return nil, errors.Errorf("columnar topn projection %d is unsupported", output)
			}
			values[output] = columnValues
		}
		return values, nil
	}
	reader, ok := child.(interface {
		ColumnarSourceColumn(*external.ColumnarBatch, *expression.Column) ([]types.Datum, bool)
	})
	if !ok {
		return nil, errors.New("columnar topn child has no source-column mapper")
	}
	values := make([][]types.Datum, len(schema.Columns))
	for i, column := range schema.Columns {
		columnValues, ok := reader.ColumnarSourceColumn(batch, column)
		if !ok {
			return nil, errors.Errorf("columnar topn column %d is unavailable", i)
		}
		values[i] = columnValues[:batch.RowCount]
	}
	return values, nil
}
