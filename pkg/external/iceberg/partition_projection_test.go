package iceberg

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testProjectionSpec(t *testing.T) (IcebergPartitionSpec, map[int]IcebergFieldBinding) {
	t.Helper()
	bindings, err := BuildFieldBindings(Schema{SchemaID: 1, Fields: []Field{{ID: 1, Name: "id", Type: "long"}, {ID: 2, Name: "ts", Type: "timestamp"}, {ID: 3, Name: "name", Type: "string"}}})
	require.NoError(t, err)
	return IcebergPartitionSpec{SpecID: 1, Fields: []IcebergPartitionField{{SourceID: 1, FieldID: 10, Name: "id_bucket", Transform: "bucket[16]"}, {SourceID: 2, FieldID: 11, Name: "ts_day", Transform: "day"}, {SourceID: 3, FieldID: 12, Name: "name_trunc", Transform: "truncate[3]"}}}, bindings
}

func TestInclusiveProjectionSupportsBucketTemporalAndTruncate(t *testing.T) {
	spec, bindings := testProjectionSpec(t)
	bucket, safe, _ := projectPartitionPredicate(spec, bindings, PartitionPredicate{Column: "id", Operation: "equal", Value: int64(10)})
	require.True(t, safe)
	require.Equal(t, "id_bucket", bucket.Column)
	require.GreaterOrEqual(t, bucket.Value.(int64), int64(0))
	require.Less(t, bucket.Value.(int64), int64(16))
	day, safe, _ := projectPartitionPredicate(spec, bindings, PartitionPredicate{Column: "ts", Operation: "equal", Value: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)})
	require.True(t, safe)
	require.Equal(t, "ts_day", day.Column)
	require.Equal(t, int64(20455), day.Value)
	trunc, safe, _ := projectPartitionPredicate(spec, bindings, PartitionPredicate{Column: "name", Operation: "equal", Value: "abcdef"})
	require.True(t, safe)
	require.Equal(t, "abc", trunc.Value)
}

func TestInclusiveProjectionRetainsUnsafePredicates(t *testing.T) {
	spec, bindings := testProjectionSpec(t)
	_, safe, _ := projectPartitionPredicate(spec, bindings, PartitionPredicate{Column: "id", Operation: "greater", Value: int64(1)})
	require.False(t, safe)
	spec.Fields[0].Transform = "future_transform"
	_, safe, _ = projectPartitionPredicate(spec, bindings, PartitionPredicate{Column: "id", Operation: "equal", Value: int64(1)})
	require.False(t, safe)
}

func TestIcebergTruncateNegativeValues(t *testing.T) {
	value, err := icebergTruncate(10, int64(-1))
	require.NoError(t, err)
	require.Equal(t, int64(-10), value)
}
