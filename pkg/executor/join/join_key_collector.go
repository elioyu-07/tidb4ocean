package join

import (
	"sync"

	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

const maxCollectedJoinKeys = 50_000

// BoundedJoinKeyCollector captures integer build keys before the probe side
// starts. It fails closed on unsupported values or budget overflow.
type BoundedJoinKeyCollector struct {
	mu       sync.Mutex
	keys     map[int64]struct{}
	nullSeen int
	overflow bool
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
		c.keys[key] = struct{}{}
		if len(c.keys) > maxCollectedJoinKeys {
			c.overflow = true
			return
		}
	}
}

func (c *BoundedJoinKeyCollector) Values() ([]int64, int, bool) {
	if c == nil {
		return nil, 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.overflow {
		return nil, c.nullSeen, false
	}
	values := make([]int64, 0, len(c.keys))
	for key := range c.keys {
		values = append(values, key)
	}
	return values, c.nullSeen, true
}
