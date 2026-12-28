package external

import (
	"errors"
	"fmt"
	"sync"

	"github.com/pingcap/tidb/pkg/types"
)

// BatchState is the monotonic lifecycle state of one external batch envelope.
type BatchState string

const (
	BatchStatePlanned      BatchState = "planned"
	BatchStateDelivered    BatchState = "delivered"
	BatchStateMaterialized BatchState = "materialized"
	BatchStateReleased     BatchState = "released"
	BatchStateFailed       BatchState = "failed"
)

var (
	ErrInvalidBatchPayload   = errors.New("invalid external batch payload")
	ErrBatchAlreadyDelivered = errors.New("external batch has already been delivered")
	ErrBatchReleased         = errors.New("external batch has been released")
	ErrBatchNotDelivered     = errors.New("external batch has not been delivered")
)

// BatchEnvelope is the single ownership boundary shared by split readers and
// SQL consumers. Exactly one of Rows or Columnar is populated at construction.
type BatchEnvelope struct {
	SplitID           string
	SnapshotID        string
	SchemaFingerprint string
	Rows              [][]types.Datum
	Columnar          *ColumnarBatch
	Bytes             int64

	mu    sync.Mutex
	state BatchState
}

func NewRowBatchEnvelope(splitID, snapshotID, schemaFingerprint string, rows [][]types.Datum) (*BatchEnvelope, error) {
	if splitID == "" || snapshotID == "" || schemaFingerprint == "" {
		return nil, fmt.Errorf("%w: identity is incomplete", ErrInvalidBatchPayload)
	}
	if rows == nil {
		rows = [][]types.Datum{}
	}
	return &BatchEnvelope{SplitID: splitID, SnapshotID: snapshotID, SchemaFingerprint: schemaFingerprint, Rows: rows, state: BatchStatePlanned}, nil
}

func NewColumnarBatchEnvelope(splitID, snapshotID, schemaFingerprint string, columnar *ColumnarBatch) (*BatchEnvelope, error) {
	if splitID == "" || snapshotID == "" || schemaFingerprint == "" {
		return nil, fmt.Errorf("%w: identity is incomplete", ErrInvalidBatchPayload)
	}
	if columnar == nil || columnar.RowCount < 0 {
		return nil, fmt.Errorf("%w: columnar payload is nil or invalid", ErrInvalidBatchPayload)
	}
	if err := columnar.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidBatchPayload, err)
	}
	if columnar.SnapshotID != "" && columnar.SnapshotID != snapshotID {
		return nil, fmt.Errorf("%w: snapshot identity mismatch", ErrInvalidBatchPayload)
	}
	if columnar.SchemaFingerprint != "" && columnar.SchemaFingerprint != schemaFingerprint {
		return nil, fmt.Errorf("%w: schema identity mismatch", ErrInvalidBatchPayload)
	}
	columnar.SnapshotID = snapshotID
	columnar.SchemaFingerprint = schemaFingerprint
	return &BatchEnvelope{SplitID: splitID, SnapshotID: snapshotID, SchemaFingerprint: schemaFingerprint, Columnar: columnar, Bytes: columnar.Bytes, state: BatchStatePlanned}, nil
}

func (b *BatchEnvelope) State() BatchState {
	if b == nil {
		return BatchStateFailed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

func (b *BatchEnvelope) Deliver() error {
	if b == nil {
		return fmt.Errorf("%w: nil batch", ErrInvalidBatchPayload)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BatchStatePlanned:
		b.state = BatchStateDelivered
		return nil
	case BatchStateDelivered, BatchStateMaterialized:
		return ErrBatchAlreadyDelivered
	case BatchStateReleased:
		return ErrBatchReleased
	default:
		return fmt.Errorf("%w: state %s", ErrInvalidBatchPayload, b.state)
	}
}

// MaterializeRows performs the only columnar-to-row conversion owned by the
// envelope. A released envelope cannot be materialized again.
func (b *BatchEnvelope) MaterializeRows() ([][]types.Datum, error) {
	if b == nil {
		return nil, ErrInvalidBatchPayload
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == BatchStateReleased {
		return nil, ErrBatchReleased
	}
	if b.state != BatchStateDelivered && b.state != BatchStateMaterialized {
		return nil, ErrBatchNotDelivered
	}
	if b.Rows != nil {
		b.state = BatchStateMaterialized
		return b.Rows, nil
	}
	if b.Columnar == nil {
		return nil, fmt.Errorf("%w: payload is empty", ErrInvalidBatchPayload)
	}
	rows, err := b.Columnar.MaterializeRows()
	if err != nil {
		b.state = BatchStateFailed
		return nil, err
	}
	b.Rows = rows
	b.state = BatchStateMaterialized
	return rows, nil
}

// Release is idempotent so cancellation racing EOF can safely clean up once at
// the owner boundary. No further materialization or delivery is allowed.
func (b *BatchEnvelope) Release() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == BatchStateReleased {
		return nil
	}
	if b.Columnar != nil {
		b.Columnar.Release()
	}
	b.Rows = nil
	b.Columnar = nil
	b.state = BatchStateReleased
	return nil
}
