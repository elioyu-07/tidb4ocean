package external

import "fmt"

// EnvelopeFromExternalBatch transfers a source batch into the canonical
// ownership contract. The caller owns the returned envelope and must release
// it on every terminal path.
func EnvelopeFromExternalBatch(splitID, snapshotID, schemaFingerprint string, batch ExternalBatch) (*BatchEnvelope, error) {
	if batch.Columnar != nil {
		return NewColumnarBatchEnvelope(splitID, snapshotID, schemaFingerprint, batch.Columnar)
	}
	if batch.Rows == nil {
		return nil, fmt.Errorf("%w: source batch has no rows or columnar payload", ErrInvalidBatchPayload)
	}
	envelope, err := NewRowBatchEnvelope(splitID, snapshotID, schemaFingerprint, batch.Rows)
	if err != nil {
		return nil, err
	}
	envelope.Bytes = batch.Bytes
	return envelope, nil
}
