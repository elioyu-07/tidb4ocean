package iceberg

import (
	"fmt"
	"math"
)

// IcebergDataFileMetrics stores optional, field-ID keyed manifest metrics.
// Missing values remain unknown; callers must not treat them as zero.
type IcebergDataFileMetrics struct {
	RecordCount      int64
	RecordCountKnown bool
	FileSizeBytes    int64
	FileSizeKnown    bool
	ValueCounts      map[string]int64
	NullValueCounts  map[string]int64
	NaNValueCounts   map[string]int64
	LowerBounds      map[string]any
	UpperBounds      map[string]any
	Provenance       string
}

func (m IcebergDataFileMetrics) Validate() error {
	if m.RecordCountKnown && m.RecordCount < 0 {
		return fmt.Errorf("%w: negative record count", ErrInvalidMetricEncoding)
	}
	if m.FileSizeKnown && m.FileSizeBytes < 0 {
		return fmt.Errorf("%w: negative file size", ErrInvalidMetricEncoding)
	}
	for fieldID, count := range m.ValueCounts {
		if count < 0 {
			return fmt.Errorf("%w: negative value count for field %s", ErrInvalidMetricEncoding, fieldID)
		}
	}
	for fieldID, count := range m.NullValueCounts {
		if count < 0 || (m.RecordCountKnown && count > m.RecordCount) {
			return fmt.Errorf("%w: invalid null count for field %s", ErrInvalidMetricEncoding, fieldID)
		}
	}
	for fieldID, count := range m.NaNValueCounts {
		if count < 0 {
			return fmt.Errorf("%w: invalid NaN count for field %s", ErrInvalidMetricEncoding, fieldID)
		}
	}
	return nil
}

func (m IcebergDataFileMetrics) EstimatedRows() (float64, bool) {
	if !m.RecordCountKnown || m.RecordCount < 0 {
		return 0, false
	}
	return float64(m.RecordCount), true
}

func (m IcebergDataFileMetrics) EstimatedBytes() (int64, bool) {
	if !m.FileSizeKnown || m.FileSizeBytes < 0 {
		return 0, false
	}
	return m.FileSizeBytes, true
}

func (m IcebergDataFileMetrics) IsFinite() bool {
	if m.RecordCountKnown && (math.IsInf(float64(m.RecordCount), 0) || math.IsNaN(float64(m.RecordCount))) {
		return false
	}
	return true
}
