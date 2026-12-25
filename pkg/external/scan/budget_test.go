package scan

import (
	"context"
	"testing"
	"time"
)

func TestBudgetPairUsesQueryAndInstanceCaps(t *testing.T) {
	pair := NewBudgetPair(Limits{Readers: 2}, Limits{Readers: 3})
	release, err := pair.Acquire(context.Background(), ResourceReaders, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := pair.Acquire(ctx, ResourceReaders, 1); err == nil {
		t.Fatal("query cap must block a third reader")
	}
}

func TestBudgetPairHonorsRemainingInstanceCapacity(t *testing.T) {
	pair := NewBudgetPair(Limits{Readers: 4}, Limits{Readers: 2})
	release, err := pair.Acquire(context.Background(), ResourceReaders, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := pair.Acquire(ctx, ResourceReaders, 1); err == nil {
		t.Fatal("instance cap must block a third aggregate reader")
	}
}

func TestBudgetReleaseIsIdempotentAndCancellationSafe(t *testing.T) {
	pair := NewBudgetPair(Limits{QueuedBatches: 1}, Limits{QueuedBatches: 1})
	release, err := pair.Acquire(context.Background(), ResourceQueuedBatches, 1)
	if err != nil {
		t.Fatal(err)
	}
	release()
	release()
	if got := pair.Used(ResourceQueuedBatches); got != 0 {
		t.Fatalf("used after idempotent release = %d, want 0", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pair.Acquire(ctx, ResourceQueuedBatches, 1); err == nil {
		t.Fatal("cancelled acquire must fail")
	}
}

func TestSharedInstanceBudgetCapsConcurrentQueries(t *testing.T) {
	instance := NewInstanceBudget(Limits{Readers: 1})
	first := NewBudgetPairWithInstance(Limits{Readers: 1}, instance)
	second := NewBudgetPairWithInstance(Limits{Readers: 1}, instance)
	releaseFirst, err := first.Acquire(context.Background(), ResourceReaders, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := second.Acquire(ctx, ResourceReaders, 1); err == nil {
		t.Fatal("shared instance cap must block a second query")
	}
	releaseFirst()
	releaseSecond, err := second.Acquire(context.Background(), ResourceReaders, 1)
	if err != nil {
		t.Fatal(err)
	}
	releaseSecond()
}
