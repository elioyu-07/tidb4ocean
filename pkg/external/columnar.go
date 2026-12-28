package external

import (
	"errors"
	"fmt"
	"sync"

	"github.com/pingcap/tidb/pkg/types"
)

// ErrInvalidColumnarBatch is returned when a typed batch violates its public
// row-count, vector, projection, or identity contract.
var ErrInvalidColumnarBatch = errors.New("invalid columnar batch")

// ErrColumnarReleased prevents consumers from observing buffers after the
// owner has released the batch.
var ErrColumnarReleased = errors.New("columnar batch has been released")

// ColumnVectorKind identifies the primitive storage owned by a ColumnVector.
// It intentionally stays independent of Arrow so external contracts remain
// source-neutral.
type ColumnVectorKind uint8

const (
	ColumnVectorInvalid ColumnVectorKind = iota
	ColumnVectorBool
	ColumnVectorInt64
	ColumnVectorUint64
	ColumnVectorFloat32
	ColumnVectorFloat64
	ColumnVectorString
	ColumnVectorBytes
	ColumnVectorDatum
)

// ColumnVector is a typed, NULL-aware primitive vector. Values contains one of
// the slices matching Kind. A nil Validity bitmap means every value is valid;
// otherwise true marks a non-NULL value. Dictionary codes are optional metadata
// retained for diagnostics and future decode-time filtering.
type ColumnVector struct {
	Kind            ColumnVectorKind
	Values          any
	Validity        []bool
	Length          int
	Bytes           int64
	DictionaryCodes []int32
	Dictionary      []types.Datum
	Provenance      string
}

func NewBoolColumnVector(values []bool, validity []bool) ColumnVector {
	return ColumnVector{Kind: ColumnVectorBool, Values: values, Validity: validity, Length: len(values), Bytes: int64(len(values))}
}
func NewInt64ColumnVector(values []int64, validity []bool) ColumnVector {
	return ColumnVector{Kind: ColumnVectorInt64, Values: values, Validity: validity, Length: len(values), Bytes: int64(len(values) * 8)}
}
func NewUint64ColumnVector(values []uint64, validity []bool) ColumnVector {
	return ColumnVector{Kind: ColumnVectorUint64, Values: values, Validity: validity, Length: len(values), Bytes: int64(len(values) * 8)}
}
func NewFloat32ColumnVector(values []float32, validity []bool) ColumnVector {
	return ColumnVector{Kind: ColumnVectorFloat32, Values: values, Validity: validity, Length: len(values), Bytes: int64(len(values) * 4)}
}
func NewFloat64ColumnVector(values []float64, validity []bool) ColumnVector {
	return ColumnVector{Kind: ColumnVectorFloat64, Values: values, Validity: validity, Length: len(values), Bytes: int64(len(values) * 8)}
}
func NewStringColumnVector(values []string, validity []bool) ColumnVector {
	var bytes int64
	for _, value := range values {
		bytes += int64(len(value))
	}
	return ColumnVector{Kind: ColumnVectorString, Values: values, Validity: validity, Length: len(values), Bytes: bytes}
}
func NewBytesColumnVector(values [][]byte, validity []bool) ColumnVector {
	var bytes int64
	for _, value := range values {
		bytes += int64(len(value))
	}
	return ColumnVector{Kind: ColumnVectorBytes, Values: values, Validity: validity, Length: len(values), Bytes: bytes}
}
func NewDatumColumnVector(values []types.Datum, validity []bool) ColumnVector {
	var bytes int64
	for _, value := range values {
		bytes += value.EstimatedMemUsage()
	}
	return ColumnVector{Kind: ColumnVectorDatum, Values: values, Validity: validity, Length: len(values), Bytes: bytes}
}

func (v ColumnVector) validate() error {
	if v.Kind == ColumnVectorInvalid || v.Values == nil || v.Length < 0 {
		return fmt.Errorf("%w: vector kind, values, or length is invalid", ErrInvalidColumnarBatch)
	}
	if len(v.Validity) != 0 && len(v.Validity) != v.Length {
		return fmt.Errorf("%w: validity has %d entries, want %d", ErrInvalidColumnarBatch, len(v.Validity), v.Length)
	}
	switch values := v.Values.(type) {
	case []bool:
		if v.Kind != ColumnVectorBool || len(values) != v.Length {
			return fmt.Errorf("%w: bool vector length mismatch", ErrInvalidColumnarBatch)
		}
	case []int64:
		if v.Kind != ColumnVectorInt64 || len(values) != v.Length {
			return fmt.Errorf("%w: int64 vector length mismatch", ErrInvalidColumnarBatch)
		}
	case []uint64:
		if v.Kind != ColumnVectorUint64 || len(values) != v.Length {
			return fmt.Errorf("%w: uint64 vector length mismatch", ErrInvalidColumnarBatch)
		}
	case []float32:
		if v.Kind != ColumnVectorFloat32 || len(values) != v.Length {
			return fmt.Errorf("%w: float32 vector length mismatch", ErrInvalidColumnarBatch)
		}
	case []float64:
		if v.Kind != ColumnVectorFloat64 || len(values) != v.Length {
			return fmt.Errorf("%w: float64 vector length mismatch", ErrInvalidColumnarBatch)
		}
	case []string:
		if v.Kind != ColumnVectorString || len(values) != v.Length {
			return fmt.Errorf("%w: string vector length mismatch", ErrInvalidColumnarBatch)
		}
	case [][]byte:
		if v.Kind != ColumnVectorBytes || len(values) != v.Length {
			return fmt.Errorf("%w: bytes vector length mismatch", ErrInvalidColumnarBatch)
		}
	case []types.Datum:
		if v.Kind != ColumnVectorDatum || len(values) != v.Length {
			return fmt.Errorf("%w: datum vector length mismatch", ErrInvalidColumnarBatch)
		}
	default:
		return fmt.Errorf("%w: unsupported vector storage %T", ErrInvalidColumnarBatch, v.Values)
	}
	return nil
}

func (v ColumnVector) isNull(row int) bool {
	return len(v.Validity) > 0 && !v.Validity[row]
}

func (v ColumnVector) datumAt(row int) (types.Datum, error) {
	if row < 0 || row >= v.Length {
		return types.Datum{}, fmt.Errorf("%w: row %d outside vector length %d", ErrInvalidColumnarBatch, row, v.Length)
	}
	if v.isNull(row) {
		return types.NewDatum(nil), nil
	}
	switch values := v.Values.(type) {
	case []bool:
		return types.NewDatum(values[row]), nil
	case []int64:
		return types.NewIntDatum(values[row]), nil
	case []uint64:
		return types.NewUintDatum(values[row]), nil
	case []float32:
		return types.NewFloat32Datum(values[row]), nil
	case []float64:
		return types.NewFloat64Datum(values[row]), nil
	case []string:
		return types.NewStringDatum(values[row]), nil
	case [][]byte:
		return types.NewBytesDatum(values[row]), nil
	case []types.Datum:
		return values[row], nil
	default:
		return types.Datum{}, fmt.Errorf("%w: unsupported vector storage %T", ErrInvalidColumnarBatch, v.Values)
	}
}

// ValueAt exposes one typed value for filter/aggregate adapters. It does not
// materialize the remaining columns or rows.
func (v ColumnVector) ValueAt(row int) (types.Datum, error) { return v.datumAt(row) }

// IsNullAt checks validity without allocating a Datum.
func (v ColumnVector) IsNullAt(row int) bool { return v.isNull(row) }

func validateSelectionPositions(rowCount int, positions []int) error {
	previous := -1
	for _, position := range positions {
		if position < 0 || position >= rowCount || position <= previous {
			return fmt.Errorf("%w: invalid selection position %d", ErrInvalidColumnarBatch, position)
		}
		previous = position
	}
	return nil
}

// SetSelection records an ordered selection without decoding any additional
// column. The selection is batch-local and can be replaced by a later filter.
func (b *ColumnarBatch) SetSelection(positions []int) error {
	if b == nil {
		return fmt.Errorf("%w: nil batch", ErrInvalidColumnarBatch)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return ErrColumnarReleased
	}
	if err := validateSelectionPositions(b.RowCount, positions); err != nil {
		return err
	}
	b.Selection = append([]int(nil), positions...)
	return nil
}

func selectColumnVector(vector ColumnVector, positions []int) ColumnVector {
	clone := vector
	clone.Length = len(positions)
	clone.Validity = make([]bool, len(positions))
	if len(vector.Validity) == 0 {
		clone.Validity = nil
	}
	switch values := vector.Values.(type) {
	case []bool:
		out := make([]bool, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	case []int64:
		out := make([]int64, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	case []uint64:
		out := make([]uint64, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	case []float32:
		out := make([]float32, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	case []float64:
		out := make([]float64, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	case []string:
		out := make([]string, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	case [][]byte:
		out := make([][]byte, len(positions))
		for i, position := range positions {
			out[i] = append([]byte(nil), values[position]...)
		}
		clone.Values = out
	case []types.Datum:
		out := make([]types.Datum, len(positions))
		for i, position := range positions {
			out[i] = values[position]
		}
		clone.Values = out
	default:
		clone.Values = nil
	}
	if len(vector.Validity) > 0 {
		for i, position := range positions {
			clone.Validity[i] = vector.Validity[position]
		}
	}
	clone.Bytes = 0
	if clone.Values != nil {
		clone.Bytes = vector.Bytes * int64(len(positions)) / int64(maxInt(vector.Length, 1))
	}
	return clone
}

func maxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}

// SelectRows creates a bounded typed batch for selected row positions. It is
// the late-materialization seam: rejected rows are never converted to Datum.
func (b *ColumnarBatch) SelectRows(positions []int) (*ColumnarBatch, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: nil batch", ErrInvalidColumnarBatch)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return nil, ErrColumnarReleased
	}
	if err := b.validateLocked(); err != nil {
		return nil, err
	}
	if err := validateSelectionPositions(b.RowCount, positions); err != nil {
		return nil, err
	}
	selected := &ColumnarBatch{RowCount: len(positions), Projection: append([]int(nil), b.Projection...), SnapshotID: b.SnapshotID, SchemaFingerprint: b.SchemaFingerprint}
	if len(b.TypedColumns) > 0 {
		selected.TypedColumns = make([]ColumnVector, len(b.TypedColumns))
		for i, vector := range b.TypedColumns {
			selected.TypedColumns[i] = selectColumnVector(vector, positions)
			selected.Bytes += selected.TypedColumns[i].Bytes
		}
	} else {
		selected.Columns = make([][]types.Datum, len(b.Columns))
		for column, values := range b.Columns {
			selected.Columns[column] = make([]types.Datum, len(positions))
			for i, position := range positions {
				selected.Columns[column][i] = values[position]
			}
			for _, value := range selected.Columns[column] {
				selected.Bytes += value.EstimatedMemUsage()
			}
		}
	}
	return selected, nil
}

// ColumnarBatch is the source-neutral bounded batch. Columns remains the
// compatibility Datum view; TypedColumns is the preferred path and is lazily
// converted only when a row consumer explicitly asks for materialization.
type ColumnarBatch struct {
	RowCount          int
	Columns           [][]types.Datum
	TypedColumns      []ColumnVector
	Projection        []int
	Selection         []int
	Nulls             [][]bool
	Bytes             int64
	SnapshotID        string
	SchemaFingerprint string

	mu       sync.Mutex
	rows     [][]types.Datum
	released bool
}

// NewTypedColumnarBatch constructs and validates a typed batch before it is
// handed across the ownership seam.
func NewTypedColumnarBatch(rowCount int, vectors []ColumnVector, projection []int, snapshotID, schemaFingerprint string) (*ColumnarBatch, error) {
	batch := &ColumnarBatch{RowCount: rowCount, TypedColumns: append([]ColumnVector(nil), vectors...), Projection: append([]int(nil), projection...), SnapshotID: snapshotID, SchemaFingerprint: schemaFingerprint}
	if err := batch.Validate(); err != nil {
		return nil, err
	}
	for _, vector := range vectors {
		batch.Bytes += vector.Bytes
	}
	return batch, nil
}

// Validate checks ownership identity and vector invariants without materializing
// rows. It is safe to call repeatedly before Release.
func (b *ColumnarBatch) Validate() error {
	if b == nil {
		return fmt.Errorf("%w: nil batch", ErrInvalidColumnarBatch)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return ErrColumnarReleased
	}
	if b.RowCount < 0 {
		return fmt.Errorf("%w: negative row count", ErrInvalidColumnarBatch)
	}
	if len(b.TypedColumns) > 0 {
		for i, vector := range b.TypedColumns {
			if err := vector.validate(); err != nil {
				return fmt.Errorf("%w: column %d: %v", ErrInvalidColumnarBatch, i, err)
			}
			if vector.Length != b.RowCount {
				return fmt.Errorf("%w: column %d has %d rows, want %d", ErrInvalidColumnarBatch, i, vector.Length, b.RowCount)
			}
		}
	}
	if len(b.Columns) > 0 {
		for i, values := range b.Columns {
			if len(values) < b.RowCount {
				return fmt.Errorf("%w: datum column %d has %d rows, want %d", ErrInvalidColumnarBatch, i, len(values), b.RowCount)
			}
		}
	}
	if len(b.Selection) > 0 {
		previous := -1
		for _, row := range b.Selection {
			if row < 0 || row >= b.RowCount || row <= previous {
				return fmt.Errorf("%w: invalid selection position %d", ErrInvalidColumnarBatch, row)
			}
			previous = row
		}
	}
	if len(b.SnapshotID) == 0 || len(b.SchemaFingerprint) == 0 {
		// Existing callers predate pinned identity on ColumnarBatch. Keep them
		// valid for compatibility; BatchEnvelope still requires explicit IDs.
		if b.SnapshotID != "" || b.SchemaFingerprint != "" {
			return fmt.Errorf("%w: snapshot/schema identity is incomplete", ErrInvalidColumnarBatch)
		}
	}
	return nil
}

// MaterializeRows creates a stable row view exactly once. Typed vectors are
// converted here only for a row-oriented consumer.
func (b *ColumnarBatch) MaterializeRows() ([][]types.Datum, error) {
	if b == nil {
		return nil, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return nil, ErrColumnarReleased
	}
	if b.rows != nil {
		return b.rows, nil
	}
	if err := b.validateLocked(); err != nil {
		return nil, err
	}
	if b.Columns != nil && len(b.TypedColumns) == 0 {
		rows := make([][]types.Datum, b.RowCount)
		for row := 0; row < b.RowCount; row++ {
			rows[row] = make([]types.Datum, len(b.Columns))
			for column, values := range b.Columns {
				rows[row][column] = values[row]
			}
		}
		b.rows = rows
		return rows, nil
	}
	columns := b.TypedColumns
	rows := make([][]types.Datum, b.RowCount)
	for row := 0; row < b.RowCount; row++ {
		rows[row] = make([]types.Datum, len(columns))
		for column, vector := range columns {
			value, err := vector.datumAt(row)
			if err != nil {
				return nil, err
			}
			rows[row][column] = value
		}
	}
	b.rows = rows
	return rows, nil
}

func (b *ColumnarBatch) validateLocked() error {
	if b.released {
		return ErrColumnarReleased
	}
	if b.RowCount < 0 {
		return fmt.Errorf("%w: negative row count", ErrInvalidColumnarBatch)
	}
	for i, vector := range b.TypedColumns {
		if err := vector.validate(); err != nil {
			return fmt.Errorf("%w: column %d: %v", ErrInvalidColumnarBatch, i, err)
		}
		if vector.Length != b.RowCount {
			return fmt.Errorf("%w: column %d has %d rows, want %d", ErrInvalidColumnarBatch, i, vector.Length, b.RowCount)
		}
	}
	for i, values := range b.Columns {
		if len(values) < b.RowCount {
			return fmt.Errorf("%w: datum column %d has %d rows, want %d", ErrInvalidColumnarBatch, i, len(values), b.RowCount)
		}
	}
	return nil
}

// Release drops all owned buffers. It is deliberately idempotent so EOF and
// cancellation can race safely at the same owner boundary.
func (b *ColumnarBatch) Release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return
	}
	b.Columns = nil
	b.TypedColumns = nil
	b.Projection = nil
	b.Selection = nil
	b.Nulls = nil
	b.rows = nil
	b.Bytes = 0
	b.released = true
}
