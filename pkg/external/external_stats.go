package external

import (
	"fmt"
	"math"
)

// ExternalPlannerStats is the source-neutral planning fact envelope. Concrete
// connectors may populate it, but generic planner code never needs to know the
// connector type or inspect object-store paths.
type ExternalPlannerStats struct {
	Rows              float64
	RowsKnown         bool
	Bytes             int64
	BytesKnown        bool
	FilesSelected     int64
	FilesPruned       int64
	MetricProvenance  []string
	UnknownReasons    []string
	SnapshotID        string
	SchemaFingerprint string
}

func (s ExternalPlannerStats) Validate() error {
	if s.RowsKnown && (s.Rows < 0 || math.IsNaN(s.Rows) || math.IsInf(s.Rows, 0)) {
		return fmt.Errorf("invalid external planner rows")
	}
	if s.BytesKnown && s.Bytes < 0 {
		return fmt.Errorf("invalid external planner bytes")
	}
	if s.FilesSelected < 0 || s.FilesPruned < 0 || s.FilesPruned > s.FilesSelected {
		return fmt.Errorf("invalid external planner file counts")
	}
	if s.SnapshotID == "" || s.SchemaFingerprint == "" {
		return fmt.Errorf("external planner stats are not pinned")
	}
	return nil
}

func (s ExternalPlannerStats) UnknownCostReasons() []string {
	result := append([]string(nil), s.UnknownReasons...)
	if !s.RowsKnown {
		result = append(result, "rows")
	}
	if !s.BytesKnown {
		result = append(result, "bytes")
	}
	return result
}
