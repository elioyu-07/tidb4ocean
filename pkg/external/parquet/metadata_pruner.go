// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"fmt"
	"sync"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
)

// MetadataPruneOptions controls local metadata-only parallelism. A worker
// never opens a data page; it evaluates the same pure predicate proof used by
// the serial path.
type MetadataPruneOptions struct {
	Workers   int
	Threshold int
	Budget    *externalscan.BudgetPair
}

// PruneRowGroupsBounded returns decisions in input order. Below Threshold (or
// when Workers <= 1) it uses the serial implementation; otherwise it runs a
// bounded local pool and stops promptly on cancellation.
func PruneRowGroupsBounded(ctx context.Context, groups []RowGroupMetadata, predicates []MetadataPredicate, options MetadataPruneOptions) ([]int, []RowGroupDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if len(groups) == 0 {
		return []int{}, []RowGroupDecision{}, nil
	}
	threshold := options.Threshold
	if threshold <= 0 {
		threshold = len(groups) + 1
	}
	if options.Workers <= 1 || len(groups) < threshold {
		selected, decisions := PruneRowGroups(groups, predicates)
		return selected, decisions, nil
	}
	workers := options.Workers
	if workers > len(groups) {
		workers = len(groups)
	}
	type result struct {
		index    int
		selected bool
		decision RowGroupDecision
	}
	jobs := make(chan int)
	results := make(chan result, len(groups))
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex
	worker := func() {
		defer wg.Done()
		for {
			select {
			case <-workerCtx.Done():
				return
			case index, ok := <-jobs:
				if !ok {
					return
				}
				var release func()
				if options.Budget != nil {
					var acquireErr error
					release, acquireErr = options.Budget.Acquire(workerCtx, externalscan.ResourceReaders, 1)
					if acquireErr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = acquireErr
							cancel()
						}
						errMu.Unlock()
						return
					}
				}
				selected, decisions := PruneRowGroups([]RowGroupMetadata{groups[index]}, predicates)
				if release != nil {
					release()
				}
				if len(decisions) != 1 {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("metadata pruning returned %d decisions for one group", len(decisions))
						cancel()
					}
					errMu.Unlock()
					return
				}
				select {
				case results <- result{index: index, selected: len(selected) == 1, decision: decisions[0]}:
				case <-workerCtx.Done():
					return
				}
			}
		}
	}
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go worker()
	}
	produceDone := false
	for index := range groups {
		select {
		case <-workerCtx.Done():
			produceDone = true
		case jobs <- index:
		}
		if produceDone {
			break
		}
	}
	close(jobs)
	wg.Wait()
	close(results)
	errMu.Lock()
	err := firstErr
	errMu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	decisions := make([]RowGroupDecision, len(groups))
	selected := make([]int, 0, len(groups))
	seen := make([]bool, len(groups))
	for item := range results {
		decisions[item.index] = item.decision
		seen[item.index] = true
		if item.selected {
			selected = append(selected, groups[item.index].Index)
		}
	}
	for index := range seen {
		if !seen[index] {
			return nil, nil, context.Canceled
		}
	}
	// Input order is stable by construction; row-group ordinals are sorted to
	// match the serial contract even when input metadata arrived unsorted.
	for i := 0; i < len(selected); i++ {
		for j := i + 1; j < len(selected); j++ {
			if selected[j] < selected[i] {
				selected[i], selected[j] = selected[j], selected[i]
			}
		}
	}
	return selected, decisions, nil
}
