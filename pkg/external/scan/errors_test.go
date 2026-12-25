package scan

import (
	"context"
	"errors"
	"testing"
)

func TestClassifyErrorPreservesCancellation(t *testing.T) {
	if got := ClassifyError(context.Canceled); !errors.Is(got, ErrCancelled) {
		t.Fatalf("class = %v, want cancelled", got)
	}
}

func TestClassifyErrorPreservesTypedTransient(t *testing.T) {
	got := ClassifyError(ErrTransient)
	if !errors.Is(got, ErrTransient) {
		t.Fatalf("class = %v, want transient", got)
	}
	if !IsRetryableBeforeDelivery(got, false) {
		t.Fatal("transient error before delivery must be retryable")
	}
	if IsRetryableBeforeDelivery(got, true) {
		t.Fatal("error after delivery must not be retryable")
	}
}

func TestClassifyErrorPermanentAndMismatchAreNotRetryable(t *testing.T) {
	for _, err := range []error{ErrPermanent, ErrAuthorization, ErrSnapshotMismatch} {
		if IsRetryableBeforeDelivery(err, false) {
			t.Fatalf("%v must not be retryable", err)
		}
	}
}
