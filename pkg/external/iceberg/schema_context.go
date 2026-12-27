package iceberg

import (
	"fmt"
	"strings"
)

// ResolveFieldID resolves a current logical column name through a validated
// field-ID schema. It is an adapter for SQL names; metrics remain keyed by ID.
func ResolveFieldID(bindings map[int]IcebergFieldBinding, name string) (int, bool) {
	name = strings.Trim(strings.TrimSpace(name), "`")
	for id, binding := range bindings {
		if strings.EqualFold(binding.Name, name) {
			return id, true
		}
	}
	return 0, false
}

func ValidateMetadataSchema(metadata TableMetadata) (map[int]IcebergFieldBinding, error) {
	schema, err := metadata.CurrentSchema()
	if err != nil {
		return nil, err
	}
	bindings, err := BuildFieldBindings(schema)
	if err != nil {
		return nil, err
	}
	for _, spec := range metadata.PartitionSpecs {
		if err := spec.Validate(bindings); err != nil {
			return nil, err
		}
	}
	return bindings, nil
}

func partitionSpecForTask(metadata TableMetadata, task ScanTask) (IcebergPartitionSpec, error) {
	if task.PartitionSpecID == 0 && len(metadata.PartitionSpecs) == 1 {
		return metadata.PartitionSpecs[0], nil
	}
	if spec, ok := metadata.PartitionSpec(task.PartitionSpecID); ok {
		return spec, nil
	}
	return IcebergPartitionSpec{}, fmt.Errorf("%w: %d", ErrPartitionSpecMissing, task.PartitionSpecID)
}
