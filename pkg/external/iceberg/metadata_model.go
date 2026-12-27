package iceberg

import (
	"fmt"
	"strings"
)

// IcebergPartitionSpec is the source-native partition spec used to write one
// or more manifests. Specs are versioned independently from the table schema.
type IcebergPartitionSpec struct {
	SpecID int                     `json:"spec-id"`
	Fields []IcebergPartitionField `json:"fields"`
}

// IcebergPartitionField binds a partition field to a schema field by ID.
type IcebergPartitionField struct {
	SourceID  int    `json:"source-id"`
	FieldID   int    `json:"field-id"`
	Name      string `json:"name"`
	Transform string `json:"transform"`
}

// IcebergFieldBinding is the stable field-ID mapping used by pruning and
// metric decoding. Ordinal is only a convenience for the Parquet adapter.
type IcebergFieldBinding struct {
	ID       int
	Name     string
	Required bool
	Type     string
	Ordinal  int
}

func (f IcebergPartitionField) Validate(schema map[int]IcebergFieldBinding) error {
	if f.SourceID <= 0 || f.FieldID <= 0 || strings.TrimSpace(f.Transform) == "" {
		return fmt.Errorf("%w: invalid partition field %d", ErrInvalidMetadata, f.FieldID)
	}
	if _, ok := schema[f.SourceID]; !ok {
		return fmt.Errorf("%w: source field %d", ErrFieldIDUnmapped, f.SourceID)
	}
	if strings.TrimSpace(f.Name) == "" {
		return fmt.Errorf("%w: partition field %d has no name", ErrInvalidMetadata, f.FieldID)
	}
	return nil
}

func (s IcebergPartitionSpec) Validate(schema map[int]IcebergFieldBinding) error {
	if s.SpecID < 0 {
		return fmt.Errorf("%w: invalid spec id %d", ErrInvalidMetadata, s.SpecID)
	}
	seen := make(map[int]struct{}, len(s.Fields))
	for _, field := range s.Fields {
		if _, ok := seen[field.FieldID]; ok {
			return fmt.Errorf("%w: duplicate partition field id %d", ErrInvalidMetadata, field.FieldID)
		}
		seen[field.FieldID] = struct{}{}
		if err := field.Validate(schema); err != nil {
			return err
		}
	}
	return nil
}

// BuildFieldBindings returns the current schema mapping keyed by Iceberg field
// ID. It intentionally rejects duplicate/invalid IDs rather than falling back
// to ordinal matching.
func BuildFieldBindings(schema Schema) (map[int]IcebergFieldBinding, error) {
	bindings := make(map[int]IcebergFieldBinding, len(schema.Fields))
	for ordinal, field := range schema.Fields {
		if field.ID <= 0 {
			return nil, fmt.Errorf("%w: field id %d", ErrFieldIDUnmapped, field.ID)
		}
		if _, exists := bindings[field.ID]; exists {
			return nil, fmt.Errorf("%w: duplicate field id %d", ErrInvalidMetadata, field.ID)
		}
		if strings.TrimSpace(field.Name) == "" {
			return nil, fmt.Errorf("%w: field %d has empty name", ErrInvalidMetadata, field.ID)
		}
		bindings[field.ID] = IcebergFieldBinding{ID: field.ID, Name: field.Name, Required: field.Required, Type: field.Type, Ordinal: ordinal}
	}
	return bindings, nil
}

func (m TableMetadata) CurrentSchema() (Schema, error) {
	for _, schema := range m.Schemas {
		if schema.SchemaID == m.CurrentSchemaID {
			return schema, nil
		}
	}
	return Schema{}, fmt.Errorf("%w: current schema %d", ErrInvalidMetadata, m.CurrentSchemaID)
}

func (m TableMetadata) PartitionSpec(id int) (IcebergPartitionSpec, bool) {
	for _, spec := range m.PartitionSpecs {
		if spec.SpecID == id {
			return spec, true
		}
	}
	return IcebergPartitionSpec{}, false
}
