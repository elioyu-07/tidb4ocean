package scan

import (
	"context"
	"fmt"
	"sync"
)

type budgetContextKey struct{}
type remotePermitHeldContextKey struct{}
type budgetWaitObserverContextKey struct{}

type BudgetWaitObserver interface {
	RecordBudgetWait(ResourceKind)
}

// WithBudget attaches a query budget to connector context so adapters can
// account remote object-store requests without importing controller internals.
func WithBudget(ctx context.Context, budget *BudgetPair) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if budget == nil {
		return ctx
	}
	return context.WithValue(ctx, budgetContextKey{}, budget)
}

func BudgetFromContext(ctx context.Context) (*BudgetPair, bool) {
	if ctx == nil {
		return nil, false
	}
	budget, ok := ctx.Value(budgetContextKey{}).(*BudgetPair)
	return budget, ok && budget != nil
}

// WithRemotePermitHeld marks a context while the controller already owns one
// remote-request permit for the current adapter call. Nested object-store
// operations must not acquire the same permit again.
func WithRemotePermitHeld(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, remotePermitHeldContextKey{}, true)
}

func RemotePermitHeld(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	held, _ := ctx.Value(remotePermitHeldContextKey{}).(bool)
	return held
}

func WithBudgetWaitObserver(ctx context.Context, observer BudgetWaitObserver) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if observer == nil {
		return ctx
	}
	return context.WithValue(ctx, budgetWaitObserverContextKey{}, observer)
}

func observeBudgetWait(ctx context.Context, kind ResourceKind) {
	if ctx == nil {
		return
	}
	if observer, ok := ctx.Value(budgetWaitObserverContextKey{}).(BudgetWaitObserver); ok && observer != nil {
		observer.RecordBudgetWait(kind)
	}
}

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

// InstanceBudget is shared by all queries in one physically isolated Lake
// process. It enforces the aggregate hard cap independently of query budgets.
type InstanceBudget struct {
	mu      sync.Mutex
	limits  Limits
	used    map[ResourceKind]int64
	changed chan struct{}
}

func NewInstanceBudget(limits Limits) *InstanceBudget {
	return &InstanceBudget{limits: limits, used: make(map[ResourceKind]int64), changed: make(chan struct{})}
}

func (b *InstanceBudget) Acquire(ctx context.Context, kind ResourceKind, amount int64) (func(), error) {
	if b == nil {
		return nil, fmt.Errorf("%w: nil instance budget", ErrInvalidSplit)
	}
	if amount <= 0 {
		return nil, fmt.Errorf("%w: resource amount must be positive", ErrInvalidSplit)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	limit := b.limits.limit(kind)
	if limit <= 0 || amount > limit {
		return nil, fmt.Errorf("%w: invalid or insufficient %s instance limit", ErrResourceLimit, kind)
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b.mu.Lock()
		if b.used[kind]+amount <= limit {
			b.used[kind] += amount
			b.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					b.mu.Lock()
					b.used[kind] -= amount
					old := b.changed
					b.changed = make(chan struct{})
					close(old)
					b.mu.Unlock()
				})
			}, nil
		}
		wait := b.changed
		b.mu.Unlock()
		observeBudgetWait(ctx, kind)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}

func (b *InstanceBudget) Used(kind ResourceKind) int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used[kind]
}

// BudgetPair combines one query-local budget with a shared instance budget.
// Admission uses the smaller available capacity at both levels.
type BudgetPair struct {
	mu        sync.Mutex
	query     Limits
	queryUsed map[ResourceKind]int64
	changed   chan struct{}
	instance  *InstanceBudget
}

func NewBudgetPair(query, instance Limits) *BudgetPair {
	return NewBudgetPairWithInstance(query, NewInstanceBudget(instance))
}

func NewBudgetPairWithInstance(query Limits, instance *InstanceBudget) *BudgetPair {
	return &BudgetPair{query: query, queryUsed: make(map[ResourceKind]int64), changed: make(chan struct{}), instance: instance}
}

func (b *BudgetPair) acquireQuery(ctx context.Context, kind ResourceKind, amount int64) (func(), error) {
	limit := b.query.limit(kind)
	if limit <= 0 || amount > limit {
		return nil, fmt.Errorf("%w: invalid or insufficient %s query limit", ErrResourceLimit, kind)
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b.mu.Lock()
		if b.queryUsed[kind]+amount <= limit {
			b.queryUsed[kind] += amount
			b.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					b.mu.Lock()
					b.queryUsed[kind] -= amount
					old := b.changed
					b.changed = make(chan struct{})
					close(old)
					b.mu.Unlock()
				})
			}, nil
		}
		wait := b.changed
		b.mu.Unlock()
		observeBudgetWait(ctx, kind)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}

func (b *BudgetPair) Acquire(ctx context.Context, kind ResourceKind, amount int64) (func(), error) {
	if amount <= 0 {
		return nil, fmt.Errorf("%w: resource amount must be positive", ErrInvalidSplit)
	}
	if b == nil || b.instance == nil {
		return nil, fmt.Errorf("%w: nil budget", ErrInvalidSplit)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	releaseQuery, err := b.acquireQuery(ctx, kind, amount)
	if err != nil {
		return nil, err
	}
	releaseInstance, err := b.instance.Acquire(ctx, kind, amount)
	if err != nil {
		releaseQuery()
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			releaseInstance()
			releaseQuery()
		})
	}, nil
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
	if b == nil || b.instance == nil {
		return 0
	}
	return b.instance.Used(kind)
}

func DefaultLimits() Limits {
	return Limits{Readers: 4, QueuedBatches: 8, Bytes: 256 << 20, RemoteRequests: 8}
}
