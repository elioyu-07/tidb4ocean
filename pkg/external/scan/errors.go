package scan

import (
	"context"
	"errors"
	"fmt"
)

var (
	ErrTransient             = errors.New("transient external scan failure")
	ErrPermanent             = errors.New("permanent external scan failure")
	ErrAuthorization         = errors.New("external scan authorization failure")
	ErrCancelled             = errors.New("external scan cancelled")
	ErrResourceLimit         = errors.New("external scan resource limit")
	ErrUnsupportedConversion = errors.New("external scan unsupported conversion")
	ErrStaleMetadata         = errors.New("external scan stale metadata")
	ErrResidualEvaluation    = errors.New("external scan residual evaluation failure")
	ErrMetadataCorrupt       = errors.New("external scan metadata corruption")
)

// ClassifyError maps connector/runtime failures into the stable scan vocabulary.
func ClassifyError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %v", ErrCancelled, err)
	case errors.Is(err, ErrTransient), errors.Is(err, ErrPermanent), errors.Is(err, ErrAuthorization), errors.Is(err, ErrResourceLimit),
		errors.Is(err, ErrUnsupportedConversion), errors.Is(err, ErrStaleMetadata), errors.Is(err, ErrResidualEvaluation), errors.Is(err, ErrMetadataCorrupt),
		errors.Is(err, ErrSnapshotMismatch), errors.Is(err, ErrSchemaMismatch), errors.Is(err, ErrIdentityMismatch):
		return err
	default:
		return fmt.Errorf("%w: %v", ErrPermanent, err)
	}
}

func IsRetryableBeforeDelivery(err error, firstBatchDelivered bool) bool {
	return !firstBatchDelivered && errors.Is(ClassifyError(err), ErrTransient)
}
