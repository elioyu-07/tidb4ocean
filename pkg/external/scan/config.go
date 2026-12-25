package scan

import (
	"fmt"
	"sync"
)

// Config is the single owner for bounded scan defaults. Query overrides are
// copied into each BudgetPair; instance limits are shared by the Runtime.
type Config struct {
	Query      Limits
	Instance   Limits
	MaxWorkers int
}

func DefaultConfig() Config {
	limits := DefaultLimits()
	return Config{Query: limits, Instance: limits, MaxWorkers: int(limits.Readers)}
}

func (c Config) Validate() error {
	if c.MaxWorkers <= 0 {
		return fmt.Errorf("%w: max workers must be positive", ErrResourceLimit)
	}
	for _, kind := range []ResourceKind{ResourceReaders, ResourceQueuedBatches, ResourceBytes, ResourceRemoteRequests} {
		if c.Query.limit(kind) <= 0 || c.Instance.limit(kind) <= 0 {
			return fmt.Errorf("%w: %s limit must be positive", ErrResourceLimit, kind)
		}
	}
	return nil
}

// Runtime owns one process-level instance budget and creates query-local pairs
// against it. A Runtime belongs to one physically isolated Lake process.
type Runtime struct {
	config   Config
	instance *InstanceBudget
}

func NewRuntime(config Config) (*Runtime, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Runtime{config: config, instance: NewInstanceBudget(config.Instance)}, nil
}

func (r *Runtime) NewQueryBudget() *BudgetPair {
	return r.NewQueryBudgetWithLimits(r.config.Query)
}

// NewQueryBudgetWithLimits applies a statement/session override while retaining
// the shared process-level instance cap.
func (r *Runtime) NewQueryBudgetWithLimits(query Limits) *BudgetPair {
	if r == nil {
		return nil
	}
	return NewBudgetPairWithInstance(query, r.instance)
}

func (r *Runtime) Config() Config {
	if r == nil {
		return Config{}
	}
	return r.config
}

var defaultRuntimeState = struct {
	sync.RWMutex
	runtime *Runtime
}{runtime: mustRuntime(DefaultConfig())}

func mustRuntime(config Config) *Runtime {
	runtime, err := NewRuntime(config)
	if err != nil {
		panic(err)
	}
	return runtime
}

func DefaultRuntime() *Runtime {
	defaultRuntimeState.RLock()
	defer defaultRuntimeState.RUnlock()
	return defaultRuntimeState.runtime
}

func SetDefaultConfig(config Config) error {
	runtime, err := NewRuntime(config)
	if err != nil {
		return err
	}
	defaultRuntimeState.Lock()
	defaultRuntimeState.runtime = runtime
	defaultRuntimeState.Unlock()
	return nil
}
