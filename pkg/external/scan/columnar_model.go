package scan

import (
	"errors"
	"fmt"
)

var (
	ErrInvalidSelection  = errors.New("invalid selection vector")
	ErrInvalidReadPlan   = errors.New("invalid batch read plan")
	ErrAggregateFallback = errors.New("batch aggregate requires fallback")
	ErrAggregateMismatch = errors.New("batch aggregate identity mismatch")
)

// SelectionVector is an ordered, batch-local set of logical row positions.
type SelectionVector struct {
	BatchID    string
	SnapshotID string
	RowCount   int
	Positions  []int
}

func (s SelectionVector) Validate() error {
	if s.RowCount < 0 || s.BatchID == "" || s.SnapshotID == "" {
		return fmt.Errorf("%w: batch identity or row count is incomplete", ErrInvalidSelection)
	}
	previous := -1
	for _, position := range s.Positions {
		if position < 0 || position >= s.RowCount || position <= previous {
			return fmt.Errorf("%w: position %d is not strictly increasing in [0,%d)", ErrInvalidSelection, position, s.RowCount)
		}
		previous = position
	}
	return nil
}

// Apply is idempotent for a selection tied to the same batch identity. A
// second application returns a copy with the same positions rather than
// compacting positions against an already-filtered row count.
func (s SelectionVector) Apply(other SelectionVector) (SelectionVector, error) {
	if err := s.Validate(); err != nil {
		return SelectionVector{}, err
	}
	if err := other.Validate(); err != nil {
		return SelectionVector{}, err
	}
	if s.BatchID != other.BatchID || s.SnapshotID != other.SnapshotID || s.RowCount != other.RowCount {
		return SelectionVector{}, fmt.Errorf("%w: selections belong to different batches", ErrInvalidSelection)
	}
	if len(s.Positions) != len(other.Positions) {
		return SelectionVector{}, fmt.Errorf("%w: applying a different selection is not idempotent", ErrInvalidSelection)
	}
	for i := range s.Positions {
		if s.Positions[i] != other.Positions[i] {
			return SelectionVector{}, fmt.Errorf("%w: selection positions differ", ErrInvalidSelection)
		}
	}
	return SelectionVector{BatchID: s.BatchID, SnapshotID: s.SnapshotID, RowCount: s.RowCount, Positions: append([]int(nil), s.Positions...)}, nil
}

// BatchReadPlan is the bounded, source-neutral plan for one batch. It is an
// admission decision, not a correctness proof: uncertainty always retains
// rows and records FallbackReason.
type BatchReadPlan struct {
	BatchID                  string
	Snapshot                 PinnedSnapshotContext
	SchemaFingerprint        string
	EagerFilterColumns       []int
	DelayedProjectionColumns []int
	SelectedRowGroups        []int
	SelectedPageRanges       []ByteRange
	IndexProof               string
	Uncertain                bool
	RemoteRequestBudget      int64
	RemoteByteBudget         int64
	MemoryBudget             int64
	FallbackReason           string
}

func (p BatchReadPlan) Validate() error {
	if err := p.Snapshot.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidReadPlan, err)
	}
	if p.BatchID == "" || p.SchemaFingerprint == "" {
		return fmt.Errorf("%w: missing batch/schema identity", ErrInvalidReadPlan)
	}
	if p.RemoteRequestBudget < 0 || p.RemoteByteBudget < 0 || p.MemoryBudget < 0 {
		return fmt.Errorf("%w: negative resource budget", ErrInvalidReadPlan)
	}
	for _, group := range p.SelectedRowGroups {
		if group < 0 {
			return fmt.Errorf("%w: negative row group", ErrInvalidReadPlan)
		}
	}
	for _, page := range p.SelectedPageRanges {
		if err := page.validate(); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidReadPlan, err)
		}
	}
	if p.Uncertain && p.FallbackReason == "" {
		return fmt.Errorf("%w: uncertain plan requires fallback reason", ErrInvalidReadPlan)
	}
	return nil
}

// AggregateIdentity prevents partial states from being merged across snapshots,
// schemas, or different SQL aggregate expressions.
type AggregateIdentity struct {
	Expression        string
	SnapshotID        string
	SchemaFingerprint string
}

func (a AggregateIdentity) Validate() error {
	if a.Expression == "" || a.SnapshotID == "" || a.SchemaFingerprint == "" {
		return fmt.Errorf("%w: aggregate identity is incomplete", ErrAggregateMismatch)
	}
	return nil
}

type BatchAggregateState struct {
	Identity       AggregateIdentity
	InputColumn    int
	GroupKey       []string
	GroupCounts    map[string]int64
	GroupSums      map[string]int64
	Count          int64
	Sum            int64
	SumSeen        bool
	InputRows      int64
	Partial        bool
	FallbackReason string
}

func (s BatchAggregateState) Validate() error {
	if err := s.Identity.Validate(); err != nil {
		return err
	}
	if s.InputColumn < -1 || s.InputRows < 0 {
		return fmt.Errorf("%w: aggregate input is invalid", ErrAggregateFallback)
	}
	if s.FallbackReason != "" {
		return fmt.Errorf("%w: %s", ErrAggregateFallback, s.FallbackReason)
	}
	return nil
}

func MergeAggregateStates(states ...BatchAggregateState) (BatchAggregateState, error) {
	if len(states) == 0 {
		return BatchAggregateState{}, fmt.Errorf("%w: no states", ErrAggregateFallback)
	}
	first := states[0]
	if err := first.Validate(); err != nil {
		return BatchAggregateState{}, err
	}
	merged := first
	merged.GroupKey = append([]string(nil), first.GroupKey...)
	merged.GroupCounts = cloneInt64Map(first.GroupCounts)
	merged.GroupSums = cloneInt64Map(first.GroupSums)
	for _, state := range states[1:] {
		if err := state.Validate(); err != nil {
			return BatchAggregateState{}, err
		}
		if state.Identity != first.Identity {
			return BatchAggregateState{}, ErrAggregateMismatch
		}
		merged.Count += state.Count
		merged.Sum += state.Sum
		merged.InputRows += state.InputRows
		merged.GroupKey = append(merged.GroupKey, state.GroupKey...)
		for key, count := range state.GroupCounts {
			merged.GroupCounts[key] += count
		}
		for key, sum := range state.GroupSums {
			merged.GroupSums[key] += sum
		}
	}
	merged.Partial = false
	return merged, nil
}

func cloneInt64Map(source map[string]int64) map[string]int64 {
	if source == nil {
		return nil
	}
	clone := make(map[string]int64, len(source))
	for key, value := range source {
		clone[key] = value
	}
	return clone
}
