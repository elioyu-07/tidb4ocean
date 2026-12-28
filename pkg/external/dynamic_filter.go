package external

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
)

// DynamicFilterRepresentation identifies the candidate-domain encoding sent to
// an external scan. Range and summary encodings are only candidate filters;
// the exact residual Join remains authoritative.
type DynamicFilterRepresentation string

const (
	DynamicFilterExact   DynamicFilterRepresentation = "exact"
	DynamicFilterRange   DynamicFilterRepresentation = "range"
	DynamicFilterSummary DynamicFilterRepresentation = "summary"
	DynamicFilterEmpty   DynamicFilterRepresentation = "empty"
	DynamicFilterUnknown DynamicFilterRepresentation = "unknown"
)

// DynamicFilterCollectionMode mirrors Trino's two collection phases: before
// build-side partitioning (broadcast/fault-tolerant) and after partitioning.
type DynamicFilterCollectionMode string

const (
	DynamicFilterPrePartitioned  DynamicFilterCollectionMode = "pre_partitioned"
	DynamicFilterPostPartitioned DynamicFilterCollectionMode = "post_partitioned"
)

// DynamicFilterBudget bounds every representation and the time spent waiting
// for it. Zero is invalid for required limits; MaxSummaryBytes is optional for
// the first exact/range implementation.
type DynamicFilterBudget struct {
	Mode               DynamicFilterCollectionMode
	MaxDistinctValues  int
	MaxSerializedBytes int
	MaxRangeRows       int
	MaxRanges          int
	MaxSummaryBytes    int
	WaitTimeout        time.Duration
}

func (b DynamicFilterBudget) Validate() error {
	if b.Mode != DynamicFilterPrePartitioned && b.Mode != DynamicFilterPostPartitioned {
		return fmt.Errorf("invalid dynamic filter collection mode %q", b.Mode)
	}
	if b.MaxDistinctValues <= 0 || b.MaxSerializedBytes <= 0 || b.MaxRangeRows <= 0 || b.MaxRanges <= 0 {
		return fmt.Errorf("dynamic filter limits must be positive")
	}
	if b.MaxSummaryBytes < 0 || b.WaitTimeout < 0 {
		return fmt.Errorf("dynamic filter optional limits must be non-negative")
	}
	return nil
}

func DefaultDynamicFilterBudget(mode DynamicFilterCollectionMode) DynamicFilterBudget {
	return DynamicFilterBudget{
		Mode: mode, MaxDistinctValues: MaxJoinKeySetValues,
		MaxSerializedBytes: MaxJoinKeySetBytes, MaxRangeRows: 1_000_000,
		MaxRanges: 1024, MaxSummaryBytes: 4 << 20, WaitTimeout: 2 * time.Second,
	}
}

// DynamicFilterInterval is an inclusive candidate range. It is safe to merge
// ranges only by creating a superset, never by narrowing the endpoints.
type DynamicFilterInterval struct {
	Min int64
	Max int64
}

func (r DynamicFilterInterval) Validate() error {
	if r.Min > r.Max {
		return fmt.Errorf("dynamic filter range min %d exceeds max %d", r.Min, r.Max)
	}
	return nil
}

// DynamicFilterDomain is the immutable source-neutral payload sent to a
// connector after collection. Values are sorted/deduplicated; NULL keys are
// counted separately and never included in equality domains.
type DynamicFilterDomain struct {
	Representation DynamicFilterRepresentation
	Column         string
	// TypeIdentity is the connector-neutral Join-key type fingerprint.  Empty
	// preserves the legacy int64 seam; non-empty values must match the pinned
	// schema contract before a connector can accept the domain.
	TypeIdentity     string
	Values           []int64
	Ranges           []DynamicFilterInterval
	NullCount        int
	SerializedBytes  int
	CollectionMode   DynamicFilterCollectionMode
	Budget           DynamicFilterBudget
	TransitionReason string
	SnapshotContext  *externalscan.PinnedSnapshotContext
}

func (d DynamicFilterDomain) Validate() error {
	if d.SnapshotContext == nil {
		return fmt.Errorf("dynamic filter snapshot context is missing")
	}
	if err := d.SnapshotContext.Validate(); err != nil {
		return err
	}
	if d.Column == "" {
		return fmt.Errorf("dynamic filter column is empty")
	}
	if d.NullCount < 0 || d.SerializedBytes < 0 {
		return fmt.Errorf("dynamic filter counts must be non-negative")
	}
	if d.Budget.Mode != "" {
		if err := d.Budget.Validate(); err != nil {
			return err
		}
		if d.Budget.Mode != d.CollectionMode {
			return fmt.Errorf("dynamic filter budget mode %q does not match domain mode %q", d.Budget.Mode, d.CollectionMode)
		}
		if d.Representation == DynamicFilterExact {
			if len(d.Values) > d.Budget.MaxDistinctValues || d.SerializedBytes > d.Budget.MaxSerializedBytes {
				return fmt.Errorf("exact dynamic filter exceeds collection budget")
			}
		}
		if d.Representation == DynamicFilterRange && len(d.Ranges) > d.Budget.MaxRanges {
			return fmt.Errorf("range dynamic filter exceeds max ranges")
		}
	}
	if d.CollectionMode != DynamicFilterPrePartitioned && d.CollectionMode != DynamicFilterPostPartitioned {
		return fmt.Errorf("invalid dynamic filter collection mode %q", d.CollectionMode)
	}
	switch d.Representation {
	case DynamicFilterExact:
		for i := 1; i < len(d.Values); i++ {
			if d.Values[i-1] >= d.Values[i] {
				return fmt.Errorf("exact dynamic filter values are not sorted and unique")
			}
		}
		if len(d.Ranges) != 0 {
			return fmt.Errorf("exact dynamic filter contains ranges")
		}
	case DynamicFilterRange:
		if len(d.Values) != 0 {
			return fmt.Errorf("range dynamic filter contains exact values")
		}
		for i, r := range d.Ranges {
			if err := r.Validate(); err != nil {
				return err
			}
			if i > 0 && d.Ranges[i-1].Max >= r.Min {
				return fmt.Errorf("range dynamic filter ranges overlap or are unsorted")
			}
		}
	case DynamicFilterSummary, DynamicFilterEmpty, DynamicFilterUnknown:
		// Summary payloads are connector-specific and empty/unknown domains carry
		// no restrictive values in this source-neutral contract.
	default:
		return fmt.Errorf("unknown dynamic filter representation %q", d.Representation)
	}
	return nil
}

// CompactDynamicFilterRanges merges overlapping or adjacent ranges into a
// superset. It never narrows the candidate set.
func CompactDynamicFilterRanges(ranges []DynamicFilterInterval, maxRanges int) ([]DynamicFilterInterval, bool) {
	if maxRanges <= 0 {
		return nil, false
	}
	if len(ranges) == 0 {
		return nil, true
	}
	copyRanges := append([]DynamicFilterInterval(nil), ranges...)
	sort.Slice(copyRanges, func(i, j int) bool {
		if copyRanges[i].Min == copyRanges[j].Min {
			return copyRanges[i].Max < copyRanges[j].Max
		}
		return copyRanges[i].Min < copyRanges[j].Min
	})
	merged := make([]DynamicFilterInterval, 0, len(copyRanges))
	for _, current := range copyRanges {
		if err := current.Validate(); err != nil {
			return nil, false
		}
		if len(merged) == 0 {
			merged = append(merged, current)
			continue
		}
		last := &merged[len(merged)-1]
		adjacent := last.Max == math.MaxInt64 || current.Min <= last.Max+1
		if adjacent {
			if current.Max > last.Max {
				last.Max = current.Max
			}
			continue
		}
		merged = append(merged, current)
		if len(merged) > maxRanges {
			return nil, false
		}
	}
	return merged, len(merged) <= maxRanges
}

// DynamicFilterDecision records the transition and application facts that are
// safe to expose through EXPLAIN/runtime diagnostics.
type DynamicFilterDecision struct {
	Domain                   DynamicFilterDomain
	TransitionReason         string
	FallbackReason           FallbackReason
	SplitEnumerationAccepted bool
	RowGroupAccepted         bool
	Completed                bool
	TimedOut                 bool
	CollectionDuration       time.Duration
	CandidateSplits          int64
	ProcessedSplits          int64
	SkippedSplits            int64
	CandidateRowGroups       int64
	ProcessedRowGroups       int64
	SkippedRowGroups         int64
	// Stage acceptance is deliberately independent: a connector may prune
	// manifests during split enumeration while retaining all row groups (or
	// vice versa).  The flags are copied into diagnostics by the reader seam.
	CollectionDistinctValues  int64
	CollectionSerializedBytes int64
	CollectionRangeCount      int64
	SnapshotID                string
}

// AwaitDynamicFilter bounds the wait before split enumeration. A timeout is a
// conservative full-scan decision; cancellation is returned to the caller so
// it can release all reader resources. Late decisions must only be applied by
// the caller to splits that have not started yet.
func AwaitDynamicFilter(ctx context.Context, ready <-chan DynamicFilterDecision, timeout time.Duration) (DynamicFilterDecision, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout < 0 {
		return DynamicFilterDecision{}, false, fmt.Errorf("dynamic filter wait timeout must be non-negative")
	}
	if ready == nil {
		return DynamicFilterDecision{FallbackReason: FallbackDynamicFilterTimeout, TimedOut: true}, true, nil
	}
	if timeout == 0 {
		select {
		case decision, ok := <-ready:
			if !ok {
				return DynamicFilterDecision{FallbackReason: FallbackDynamicFilterTimeout, TimedOut: true}, true, nil
			}
			return decision, false, nil
		default:
			return DynamicFilterDecision{FallbackReason: FallbackDynamicFilterTimeout, TimedOut: true}, true, nil
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return DynamicFilterDecision{}, false, ctx.Err()
	case decision, ok := <-ready:
		if !ok {
			return DynamicFilterDecision{FallbackReason: FallbackDynamicFilterTimeout, TimedOut: true}, true, nil
		}
		return decision, false, nil
	case <-timer.C:
		return DynamicFilterDecision{FallbackReason: FallbackDynamicFilterTimeout, TimedOut: true}, true, nil
	}
}

// DynamicFilterCollector follows Trino's exact-domain -> min/max transition.
// It never keeps an unbounded exact payload after a limit is crossed.
type DynamicFilterCollector struct {
	budget     DynamicFilterBudget
	column     string
	snapshot   *externalscan.PinnedSnapshotContext
	values     map[int64]struct{}
	nullCount  int
	rangeMin   int64
	rangeMax   int64
	rangeRows  int
	hasRange   bool
	fallback   FallbackReason
	transition string
	started    time.Time
}

func NewDynamicFilterCollector(column string, budget DynamicFilterBudget, snapshot *externalscan.PinnedSnapshotContext) (*DynamicFilterCollector, error) {
	if column == "" {
		return nil, fmt.Errorf("dynamic filter column is empty")
	}
	if err := budget.Validate(); err != nil {
		return nil, err
	}
	if snapshot == nil {
		return nil, fmt.Errorf("dynamic filter snapshot context is missing")
	}
	if err := snapshot.Validate(); err != nil {
		return nil, err
	}
	return &DynamicFilterCollector{budget: budget, column: column, snapshot: snapshot, values: make(map[int64]struct{}), started: time.Now()}, nil
}

func (c *DynamicFilterCollector) AddNull() {
	if c == nil || c.fallback != "" {
		return
	}
	c.nullCount++
}

func (c *DynamicFilterCollector) Add(value int64) {
	if c == nil || c.fallback != "" {
		return
	}
	if c.hasRange {
		if !c.hasRange || value < c.rangeMin {
			c.rangeMin = value
		}
		if !c.hasRange || value > c.rangeMax {
			c.rangeMax = value
		}
		c.hasRange = true
		c.rangeRows++
		if c.rangeRows > c.budget.MaxRangeRows {
			c.fallback = FallbackDynamicFilterRangeRows
		}
		return
	}
	if _, exists := c.values[value]; exists {
		return
	}
	c.values[value] = struct{}{}
	if len(c.values)*8 > c.budget.MaxSerializedBytes || len(c.values) > c.budget.MaxDistinctValues {
		c.transitionToRange()
	}
}

func (c *DynamicFilterCollector) transitionToRange() {
	if c.hasRange || c.fallback != "" {
		return
	}
	if len(c.values) == 0 {
		return
	}
	c.hasRange = true
	c.transition = "exact_limit_exceeded"
	c.rangeRows = len(c.values)
	first := true
	for value := range c.values {
		if first || value < c.rangeMin {
			c.rangeMin = value
		}
		if first || value > c.rangeMax {
			c.rangeMax = value
		}
		first = false
	}
	c.values = nil
	if c.rangeRows > c.budget.MaxRangeRows {
		c.fallback = FallbackDynamicFilterRangeRows
	}
}

func (c *DynamicFilterCollector) Fallback(reason FallbackReason) {
	if c != nil && c.fallback == "" {
		c.fallback = reason
	}
}

func (c *DynamicFilterCollector) Decision() (DynamicFilterDecision, error) {
	if c == nil {
		return DynamicFilterDecision{}, fmt.Errorf("dynamic filter collector is nil")
	}
	domain := DynamicFilterDomain{Column: c.column, NullCount: c.nullCount, CollectionMode: c.budget.Mode, Budget: c.budget, TransitionReason: c.transition, SnapshotContext: c.snapshot}
	if c.fallback != "" {
		domain.Representation = DynamicFilterUnknown
		return DynamicFilterDecision{Domain: domain, FallbackReason: c.fallback, TransitionReason: c.transition,
			CollectionDistinctValues: int64(len(c.values)), CollectionSerializedBytes: int64(len(c.values) * 8),
			SnapshotID: c.snapshot.SnapshotID, CollectionDuration: time.Since(c.started)}, nil
	}
	if c.hasRange {
		// A min/max envelope that is orders of magnitude wider than the
		// observed keys is effectively a full scan. Refuse to advertise a
		// misleading range; this is a usefulness guard, not a correctness
		// requirement, and the residual Join remains authoritative.
		span := uint64(0)
		if c.rangeMax >= c.rangeMin {
			span = uint64(c.rangeMax) - uint64(c.rangeMin)
			if c.rangeMax < 0 || c.rangeMin < 0 {
				span = uint64(c.rangeMax - c.rangeMin)
			}
		}
		if c.rangeRows > 0 && span > uint64(c.rangeRows)*1024 {
			domain.Representation = DynamicFilterUnknown
			return DynamicFilterDecision{Domain: domain, FallbackReason: FallbackDynamicFilterRangeTooBroad,
				TransitionReason: c.transition, CollectionDistinctValues: int64(c.rangeRows),
				CollectionSerializedBytes: 16, SnapshotID: c.snapshot.SnapshotID,
				CollectionDuration: time.Since(c.started), Completed: true}, nil
		}
	}
	if c.hasRange {
		domain.Representation = DynamicFilterRange
		domain.Ranges = []DynamicFilterInterval{{Min: c.rangeMin, Max: c.rangeMax}}
		domain.SerializedBytes = 16
	} else if len(c.values) == 0 {
		domain.Representation = DynamicFilterEmpty
	} else {
		domain.Representation = DynamicFilterExact
		domain.Values = make([]int64, 0, len(c.values))
		for value := range c.values {
			domain.Values = append(domain.Values, value)
		}
		sort.Slice(domain.Values, func(i, j int) bool { return domain.Values[i] < domain.Values[j] })
		domain.SerializedBytes = len(domain.Values) * 8
	}
	if err := domain.Validate(); err != nil {
		return DynamicFilterDecision{}, err
	}
	decision := DynamicFilterDecision{Domain: domain, TransitionReason: c.transition,
		CollectionDistinctValues: int64(len(c.values)), CollectionSerializedBytes: int64(domain.SerializedBytes),
		SnapshotID: c.snapshot.SnapshotID, CollectionDuration: time.Since(c.started), Completed: true}
	if c.hasRange {
		decision.CollectionDistinctValues = int64(c.rangeRows)
		decision.CollectionRangeCount = int64(len(domain.Ranges))
	}
	return decision, nil
}
