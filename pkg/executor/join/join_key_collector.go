package join

import (
	"sync"

	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

const maxCollectedJoinKeys = 50_000
const maxCollectedJoinRangeRows = 1_000_000

// BoundedJoinKeyCollector captures integer build keys before the probe side
// starts. It fails closed on unsupported values or budget overflow.
type BoundedJoinKeyCollector struct {
	mu        sync.Mutex
	keys      map[int64]struct{}
	nullSeen  int
	overflow  bool
	rangeMode bool
	rangeMin  int64
	rangeMax  int64
	rangeRows int
}

func NewBoundedJoinKeyCollector() *BoundedJoinKeyCollector {
	return &BoundedJoinKeyCollector{keys: make(map[int64]struct{})}
}

func (c *BoundedJoinKeyCollector) AddChunk(chk *chunk.Chunk, column int, fieldType *types.FieldType) {
	if c == nil || chk == nil || fieldType == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.overflow {
		return
	}
	for rowIndex := 0; rowIndex < chk.NumRows(); rowIndex++ {
		value := chk.GetRow(rowIndex).GetDatum(column, fieldType)
		if value.IsNull() {
			c.nullSeen++
			continue
		}
		var key int64
		switch value.Kind() {
		case types.KindInt64:
			key = value.GetInt64()
		case types.KindUint64:
			unsigned := value.GetUint64()
			if unsigned > uint64(^uint64(0)>>1) {
				c.overflow = true
				return
			}
			key = int64(unsigned)
		default:
			c.overflow = true
			return
		}
		if c.rangeMode {
			if c.rangeRows == 0 || key < c.rangeMin {
				c.rangeMin = key
			}
			if c.rangeRows == 0 || key > c.rangeMax {
				c.rangeMax = key
			}
			c.rangeRows++
			if c.rangeRows > maxCollectedJoinRangeRows {
				c.overflow = true
				return
			}
			continue
		}
		c.keys[key] = struct{}{}
		if len(c.keys) > maxCollectedJoinKeys {
			c.rangeMode = true
			c.rangeRows = len(c.keys)
			if c.rangeRows > maxCollectedJoinRangeRows {
				c.overflow = true
				return
			}
			first := true
			for existing := range c.keys {
				if first || existing < c.rangeMin {
					c.rangeMin = existing
				}
				if first || existing > c.rangeMax {
					c.rangeMax = existing
				}
				first = false
			}
			c.keys = nil
		}
	}
}

func (c *BoundedJoinKeyCollector) Values() ([]int64, int, bool) {
	if c == nil {
		return nil, 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.overflow || c.rangeMode {
		return nil, c.nullSeen, false
	}
	values := make([]int64, 0, len(c.keys))
	for key := range c.keys {
		values = append(values, key)
	}
	return values, c.nullSeen, true
}

// Range returns the bounded min/max domain collected after the exact key
// budget was crossed. Unsupported values still return ok=false so callers can
// retain the ordinary full-scan path.
func (c *BoundedJoinKeyCollector) Range() (min, max int64, rows int, ok bool) {
	if c == nil {
		return 0, 0, 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.overflow || !c.rangeMode || c.rangeRows == 0 {
		return 0, 0, 0, false
	}
	return c.rangeMin, c.rangeMax, c.rangeRows, true
}
