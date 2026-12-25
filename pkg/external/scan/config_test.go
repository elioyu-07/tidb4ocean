package scan

import (
	"context"
	"testing"
	"time"
)

func TestRuntimeConfigSharesInstanceBudgetAcrossQueries(t *testing.T) {
	limits := Limits{Readers: 1, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1}
	runtime, err := NewRuntime(Config{Query: limits, Instance: limits, MaxWorkers: 1})
	if err != nil {
		t.Fatal(err)
	}
	first := runtime.NewQueryBudget()
	second := runtime.NewQueryBudget()
	release, err := first.Acquire(context.Background(), ResourceReaders, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := second.Acquire(ctx, ResourceReaders, 1); err == nil {
		t.Fatal("runtime instance cap must be shared")
	}
}

func TestRuntimeConfigRejectsMissingLimits(t *testing.T) {
	limits := Limits{Readers: 1, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1}
	if _, err := NewRuntime(Config{Query: limits, Instance: Limits{Readers: 0, QueuedBatches: 1, Bytes: 1, RemoteRequests: 1}}); err == nil {
		t.Fatal("zero instance cap must fail")
	}
}
