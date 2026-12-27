package iceberg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIcebergDataFileMetricsValidateAndUnknown(t *testing.T) {
	metrics := IcebergDataFileMetrics{RecordCount: 10, RecordCountKnown: true, FileSizeBytes: 100, FileSizeKnown: true, NullValueCounts: map[string]int64{"1": 2}, Provenance: "manifest"}
	require.NoError(t, metrics.Validate())
	rows, known := metrics.EstimatedRows()
	require.True(t, known)
	require.Equal(t, float64(10), rows)
	unknown := IcebergDataFileMetrics{}
	_, known = unknown.EstimatedRows()
	require.False(t, known)
}

func TestIcebergDataFileMetricsRejectInvalidCounts(t *testing.T) {
	err := (IcebergDataFileMetrics{RecordCount: 1, RecordCountKnown: true, NullValueCounts: map[string]int64{"1": 2}}).Validate()
	require.ErrorIs(t, err, ErrInvalidMetricEncoding)
}
