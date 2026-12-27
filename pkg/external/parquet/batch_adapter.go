package parquet

import "github.com/pingcap/tidb/pkg/external"

// EnvelopeFromBatch adapts a Parquet decoder batch to the canonical ownership
// contract. Reader orchestration can adopt it incrementally without coupling
// low-level split control to SQL executor types.
func EnvelopeFromBatch(splitID, snapshotID, schemaFingerprint string, batch external.ExternalBatch) (*external.BatchEnvelope, error) {
	return external.EnvelopeFromExternalBatch(splitID, snapshotID, schemaFingerprint, batch)
}
