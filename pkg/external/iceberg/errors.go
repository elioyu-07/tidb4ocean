package iceberg

import "errors"

// Stable metadata error classes used by the Catalog/manifest boundary.  Error
// messages may add safe identifiers, but must never contain credentials,
// signed URLs, or raw object-store paths.
var (
	ErrUnsupportedFormatVersion   = errors.New("unsupported Iceberg format version")
	ErrUnsupportedManifestContent = errors.New("unsupported Iceberg manifest content")
	ErrDeleteSemanticsUnsupported = errors.New("Iceberg delete semantics are unsupported")
	ErrPartitionSpecMissing       = errors.New("Iceberg partition spec is missing")
	ErrFieldIDUnmapped            = errors.New("Iceberg field ID is unmapped")
	ErrInvalidMetricEncoding      = errors.New("invalid Iceberg metric encoding")
	ErrDuplicateDataFile          = errors.New("duplicate live Iceberg data file")
)
