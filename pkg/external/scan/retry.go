package scan

// SplitAttemptState describes the lifecycle of one bounded reader attempt.
// A split may move to a retry only before firstBatchDelivered becomes true.
type SplitAttemptState string

const (
	AttemptPlanned   SplitAttemptState = "planned"
	AttemptOpening   SplitAttemptState = "opening"
	AttemptReading   SplitAttemptState = "reading"
	AttemptDelivered SplitAttemptState = "delivered"
	AttemptSucceeded SplitAttemptState = "succeeded"
	AttemptFailed    SplitAttemptState = "failed"
)

// SplitAttempt is controller-local state used to enforce the retry boundary.
// It intentionally carries no connector-specific reader or credential data.
type SplitAttempt struct {
	SplitID             string
	Attempt             int
	MaxAttempts         int
	State               SplitAttemptState
	FirstBatchDelivered bool
}

func newSplitAttempt(splitID string, attempt, maxAttempts int) SplitAttempt {
	return SplitAttempt{SplitID: splitID, Attempt: attempt, MaxAttempts: maxAttempts, State: AttemptPlanned}
}

func (a *SplitAttempt) canRetry(err error) bool {
	return a != nil && a.Attempt < a.MaxAttempts && IsRetryableBeforeDelivery(err, a.FirstBatchDelivered)
}
