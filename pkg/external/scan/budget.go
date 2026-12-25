package scan

import (
	"context"
	"fmt"
	"sync"
)

type ResourceKind string

const (
	ResourceReaders        ResourceKind = "readers"
	ResourceQueuedBatches  ResourceKind = "queued_batches"
	ResourceBytes          ResourceKind = "bytes_in_flight"
	ResourceRemoteRequests ResourceKind = "remote_requests"
)

type Limits struct {
	Readers        int64
	QueuedBatches  int64
	Bytes          int64
	RemoteRequests int64
}

func (l Limits) limit(kind ResourceKind) int64 {
	switch kind {
	case ResourceReaders:
		return l.Readers
	case ResourceQueuedBatches:
		return l.QueuedBatches
	case ResourceBytes:
		return l.Bytes
	case ResourceRemoteRequests:
		return l.RemoteRequests
	default:
		return 0
	}
}

// BudgetPair atomically admits a resource against one query budget and one
// aggregate Lake-instance budget. The smaller available capacity wins.
type BudgetPair struct {
	mu           sync.Mutex
	query        Limits
	instance     Limits
	queryUsed    map[ResourceKind]int64
	instanceUsed map[ResourceKind]int64
	changed      chan struct{}
}

func NewBudgetPair(query, instance Limits) *BudgetPair {
	return &BudgetPair{query: query, instance: instance, queryUsed: make(map[ResourceKind]int64), instanceUsed: make(map[ResourceKind]int64), changed: make(chan struct{})}
}

func (b *BudgetPair) Acquire(ctx context.Context, kind ResourceKind, amount int64) (func(), error) {
	if amount <= 0 {
		return nil, fmt.Errorf("%w: resource amount must be positive", ErrInvalidSplit)
	}
	if b == nil {
		return nil, fmt.Errorf("%w: nil budget", ErrInvalidSplit)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b.mu.Lock()
		qLimit, iLimit := b.query.limit(kind), b.instance.limit(kind)
		if qLimit <= 0 || iLimit <= 0 || amount > qLimit || amount > iLimit {
			b.mu.Unlock()
			return nil, fmt.Errorf("%w: invalid or insufficient %s limit", ErrResourceLimit, kind)
		}
		if b.queryUsed[kind]+amount <= qLimit && b.instanceUsed[kind]+amount <= iLimit {
			b.queryUsed[kind] += amount
			b.instanceUsed[kind] += amount
			b.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					b.mu.Lock()
					b.queryUsed[kind] -= amount
					b.instanceUsed[kind] -= amount
					old := b.changed
					b.changed = make(chan struct{})
					close(old)
					b.mu.Unlock()
				})
			}, nil
		}
		wait := b.changed
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}

func (b *BudgetPair) Used(kind ResourceKind) int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.queryUsed[kind]
}

func (b *BudgetPair) InstanceUsed(kind ResourceKind) int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.instanceUsed[kind]
}

func DefaultLimits() Limits {
	return Limits{Readers: 4, QueuedBatches: 8, Bytes: 256 << 20, RemoteRequests: 8}
}
