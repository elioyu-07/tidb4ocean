package iceberg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIcebergMetadataModelsValidateFieldIDsAndSpecs(t *testing.T) {
	metadata := TableMetadata{
		CurrentSchemaID: 1,
		Schemas:         []Schema{{SchemaID: 1, Fields: []Field{{ID: 1, Name: "order_date", Type: "date"}, {ID: 2, Name: "id", Type: "long"}}}},
		PartitionSpecs:  []IcebergPartitionSpec{{SpecID: 7, Fields: []IcebergPartitionField{{SourceID: 1, FieldID: 1000, Name: "order_day", Transform: "day"}}}},
	}
	bindings, err := ValidateMetadataSchema(metadata)
	require.NoError(t, err)
	require.Equal(t, "order_date", bindings[1].Name)
	require.Equal(t, 7, metadata.PartitionSpecs[0].SpecID)
}

func TestIcebergMetadataModelsRejectDuplicateOrUnmappedIDs(t *testing.T) {
	_, err := BuildFieldBindings(Schema{SchemaID: 1, Fields: []Field{{ID: 1, Name: "a"}, {ID: 1, Name: "b"}}})
	require.ErrorIs(t, err, ErrInvalidMetadata)
	metadata := TableMetadata{CurrentSchemaID: 1, Schemas: []Schema{{SchemaID: 1, Fields: []Field{{ID: 1, Name: "a"}}}}, PartitionSpecs: []IcebergPartitionSpec{{SpecID: 2, Fields: []IcebergPartitionField{{SourceID: 99, FieldID: 100, Name: "missing", Transform: "identity"}}}}}
	_, err = ValidateMetadataSchema(metadata)
	require.ErrorIs(t, err, ErrFieldIDUnmapped)
}
