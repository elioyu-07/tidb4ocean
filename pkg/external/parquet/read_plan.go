package parquet

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/external/scan"
)

// ColumnarReadPlanRequest contains only source-neutral admission inputs; the
// caller supplies the already-pinned snapshot context and bounded page work.
type ColumnarReadPlanRequest struct {
	BatchID             string
	Snapshot            scan.PinnedSnapshotContext
	SchemaFingerprint   string
	FilterColumns       []int
	ProjectionColumns   []int
	CandidateRowGroups  []int
	SelectedPageRanges  []PageReadRange
	TotalRowGroups      int
	IndexProof          string
	Uncertain           bool
	FallbackReason      string
	RemoteRequestBudget int64
	RemoteByteBudget    int64
	MemoryBudget        int64
	ObjectPath          string
}

// BuildReadPlan validates identity and converts Parquet page ranges into the
// connector-neutral bounded plan. It never turns uncertainty into exclusion.
func BuildReadPlan(request ColumnarReadPlanRequest) (scan.BatchReadPlan, error) {
	if request.BatchID == "" {
		return scan.BatchReadPlan{}, fmt.Errorf("%w: missing batch id", scan.ErrInvalidSplit)
	}
	if request.SchemaFingerprint == "" {
		return scan.BatchReadPlan{}, fmt.Errorf("%w: missing schema fingerprint", scan.ErrSchemaMismatch)
	}
	plan := scan.BatchReadPlan{
		BatchID: request.BatchID, Snapshot: request.Snapshot, SchemaFingerprint: request.SchemaFingerprint,
		EagerFilterColumns: append([]int(nil), request.FilterColumns...), DelayedProjectionColumns: append([]int(nil), request.ProjectionColumns...),
		SelectedRowGroups: append([]int(nil), request.CandidateRowGroups...), IndexProof: request.IndexProof, Uncertain: request.Uncertain,
		FallbackReason: request.FallbackReason, RemoteRequestBudget: request.RemoteRequestBudget, RemoteByteBudget: request.RemoteByteBudget, MemoryBudget: request.MemoryBudget,
	}
	for _, page := range request.SelectedPageRanges {
		if page.Offset < 0 || page.Length <= 0 {
			plan.Uncertain = true
			if plan.FallbackReason == "" {
				plan.FallbackReason = "invalid_page_range"
			}
			break
		}
		plan.SelectedPageRanges = append(plan.SelectedPageRanges, scan.ByteRange{Path: request.ObjectPath, Start: page.Offset, End: page.Offset + page.Length})
	}
	if request.TotalRowGroups > 0 && !plan.Uncertain && !admitColumnarReadPlan(request.TotalRowGroups, len(request.CandidateRowGroups), request) {
		plan.Uncertain = true
		plan.FallbackReason = "cost_exceeds_expected_savings"
		plan.SelectedPageRanges = nil
	}
	if err := plan.Validate(); err != nil {
		return scan.BatchReadPlan{}, err
	}
	return plan, nil
}

func admitColumnarReadPlan(totalGroups, candidateGroups int, request ColumnarReadPlanRequest) bool {
	if request.Uncertain || candidateGroups <= 0 || totalGroups <= 0 {
		return false
	}
	if candidateGroups <= maxOptionalIndexCandidates {
		return true
	}
	return candidateGroups*2 <= totalGroups
}

// ReadPlanAdmitted is exported for admission diagnostics and tests. A plan
// with uncertainty or a classified fallback is never admitted.
func ReadPlanAdmitted(plan scan.BatchReadPlan) bool {
	return !plan.Uncertain && plan.FallbackReason == "" && len(plan.EagerFilterColumns) > 0
}
