package scan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

// ErrDynamicFilterNotReady is returned by DynamicFilterAdmission.Wait when
// the filter-specific bounded wait expires. It is distinct from the query
// context deadline, which must still cancel the entire scan.
var ErrDynamicFilterNotReady = errors.New("dynamic filter readiness timeout")

// SplitReader owns one validated ScanSplit. It must not reload Catalog metadata
// or substitute a newer Snapshot while reading.
type SplitReader interface {
	Open(context.Context, ScanSplit) error
	Next(context.Context) (ExternalBatch, error)
	Close() error
}

// SplitReaderDiagnosticProvider is an optional split-reader seam for
// connector-specific counters that are only known after the reader has
// inspected source metadata.  The controller aggregates row-group pruning
// and remote read counters without coupling the scan package to a connector
// implementation.  Implementations must return redacted, statement-local
// facts only.
type SplitReaderDiagnosticProvider interface {
	ScanDiagnostic() ScanDiagnostic
}

// SplitReaderFactory creates a reader for one split. The controller owns the
// resulting reader lifecycle and closes it on every terminal path.
type SplitReaderFactory interface {
	NewSplitReader(context.Context, ScanSplit) (SplitReader, error)
}

// BatchConsumer receives completion-order batches. It must release ownership
// or return an error; the controller never promises global ordering.
type BatchConsumer interface {
	Consume(context.Context, ExternalBatch) error
}

// ControllerConfig contains immutable inputs for a query-local controller.
type ControllerConfig struct {
	Snapshot   PinnedSnapshotContext
	Splits     []ScanSplit
	Budget     *BudgetPair
	Factory    SplitReaderFactory
	Consumer   BatchConsumer
	Diagnostic *DiagnosticRecorder
	// MaxAttempts bounds retries for one split. A zero value uses the V1
	// default of two total attempts (one initial read plus one retry).
	MaxAttempts int
	// DynamicFilterAdmission is optional. Wait is called once before split
	// enumeration; Admit is called immediately before each split is queued.
	// Therefore a late decision can only remove work that has not started yet.
	// A timeout from Wait is treated as a conservative full scan, while
	// cancellation/fatal errors abort the controller and release resources.
	DynamicFilterAdmission DynamicFilterAdmission
}

type DynamicFilterAdmission interface {
	Wait(context.Context) error
	Admit(ScanSplit) bool
}

// ParallelController executes validated file-level splits with bounded local
// concurrency. It owns reader and resource-permit cleanup for every split.
type ParallelController struct {
	*Controller
	config     ControllerConfig
	maxWorkers int
}

func NewParallelController(config ControllerConfig, maxWorkers int) (*ParallelController, error) {
	if maxWorkers <= 0 {
		return nil, fmt.Errorf("%w: max workers must be positive", ErrInvalidSplit)
	}
	controller := &ParallelController{Controller: NewController(nil), config: config, maxWorkers: maxWorkers}
	if controller.config.Diagnostic != nil {
		controller.config.Diagnostic.SetSplitCount(int64(len(config.Splits)))
		concurrency := maxWorkers
		if len(config.Splits) > 0 && len(config.Splits) < concurrency {
			concurrency = len(config.Splits)
		}
		controller.config.Diagnostic.SetConcurrency(int64(concurrency))
		controller.config.Diagnostic.AddFiles(int64(len(config.Splits)), 0, 0)
	}
	if len(config.Splits) == 0 {
		return controller, nil
	}
	if config.Factory == nil || config.Consumer == nil || config.Budget == nil {
		return nil, fmt.Errorf("%w: controller dependencies are incomplete", ErrInvalidSplit)
	}
	if err := config.Snapshot.Validate(); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(config.Splits))
	for _, split := range config.Splits {
		if err := config.Snapshot.ValidateSplit(split); err != nil {
			return nil, err
		}
		if err := split.ValidateForV1(); err != nil {
			return nil, err
		}
		if _, ok := seen[split.SplitID]; ok {
			return nil, fmt.Errorf("%w: duplicate split ID %q", ErrInvalidSplit, split.SplitID)
		}
		seen[split.SplitID] = struct{}{}
	}
	return controller, nil
}

func (p *ParallelController) Run(parent context.Context) error {
	if parent == nil {
		parent = context.Background()
	}
	if err := p.Start(); err != nil {
		return err
	}
	if err := parent.Err(); err != nil {
		if p.config.Diagnostic != nil {
			p.config.Diagnostic.MarkCancelled()
		}
		_ = p.Cancel(err)
		return err
	}
	if len(p.config.Splits) == 0 {
		if p.config.Diagnostic != nil {
			p.config.Diagnostic.SetFinalState(StateSucceeded)
		}
		return p.Succeed()
	}
	useDynamicFilter := p.config.DynamicFilterAdmission != nil
	if useDynamicFilter {
		if err := p.config.DynamicFilterAdmission.Wait(parent); err != nil {
			if errors.Is(err, ErrDynamicFilterNotReady) {
				useDynamicFilter = false
				if p.config.Diagnostic != nil {
					p.config.Diagnostic.MarkDynamicFilterTimedOut()
				}
			} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				if p.config.Diagnostic != nil {
					p.config.Diagnostic.MarkCancelled()
				}
				_ = p.Cancel(err)
				return err
			} else {
				if p.config.Diagnostic != nil {
					p.config.Diagnostic.SetFinalState(StateFailed)
				}
				_ = p.Fail(err)
				return err
			}
		}
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	jobs := make(chan ScanSplit)
	var workers sync.WaitGroup
	var firstErr error
	var completed int
	var completedMu sync.Mutex
	var errOnce sync.Once
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = ClassifyError(err)
			cancel()
		})
	}
	worker := func() {
		defer workers.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case split, ok := <-jobs:
				if !ok {
					return
				}
				if useDynamicFilter && p.config.Diagnostic != nil {
					p.config.Diagnostic.AddDynamicFilterSplitProcessed()
				}
				if err := p.runSplit(ctx, split); err != nil {
					recordErr(err)
					return
				}
				completedMu.Lock()
				completed++
				completedMu.Unlock()
			}
		}
	}
	workers.Add(p.maxWorkers)
	for i := 0; i < p.maxWorkers; i++ {
		go worker()
	}
produce:
	for _, split := range p.config.Splits {
		if useDynamicFilter && !p.config.DynamicFilterAdmission.Admit(split) {
			if p.config.Diagnostic != nil {
				p.config.Diagnostic.AddDynamicFilterSplitSkipped()
			}
			continue
		}
		select {
		case <-ctx.Done():
			break produce
		case jobs <- split:
			// The select above intentionally only admits a split once the
			// worker handoff is possible. A filter arriving after another
			// worker started cannot affect that in-flight split.
		}
	}
	close(jobs)
	workers.Wait()
	if firstErr != nil {
		if errors.Is(firstErr, context.Canceled) || errors.Is(firstErr, context.DeadlineExceeded) || errors.Is(firstErr, ErrCancelled) {
			if p.config.Diagnostic != nil {
				p.config.Diagnostic.MarkCancelled()
			}
			_ = p.Cancel(firstErr)
		} else {
			if p.config.Diagnostic != nil {
				p.config.Diagnostic.SetFinalState(StateFailed)
			}
			_ = p.Fail(firstErr)
		}
		return firstErr
	}
	completedMu.Lock()
	allCompleted := completed == len(p.config.Splits)
	completedMu.Unlock()
	if err := parent.Err(); err != nil && !allCompleted {
		if p.config.Diagnostic != nil {
			p.config.Diagnostic.MarkCancelled()
		}
		_ = p.Cancel(err)
		return err
	}
	if p.config.Diagnostic != nil {
		p.config.Diagnostic.SetFinalState(StateSucceeded)
	}
	return p.Succeed()
}

func (p *ParallelController) runSplit(ctx context.Context, split ScanSplit) (err error) {
	if p.config.Diagnostic != nil {
		p.config.Diagnostic.AddActive(1)
		defer p.config.Diagnostic.AddActive(-1)
	}
	maxAttempts := p.config.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 2
	}
	for attemptNumber := 1; attemptNumber <= maxAttempts; attemptNumber++ {
		attempt := newSplitAttempt(split.SplitID, attemptNumber, maxAttempts)
		if err := p.runSplitAttempt(ctx, split, &attempt); err != nil {
			if attempt.canRetry(err) {
				if p.config.Diagnostic != nil {
					p.config.Diagnostic.AddRetry()
				}
				continue
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("%w: split %s exhausted retry attempts", ErrTransient, split.SplitID)
}

func (p *ParallelController) runSplitAttempt(ctx context.Context, split ScanSplit, attempt *SplitAttempt) (err error) {
	ctx = WithBudget(ctx, p.config.Budget)
	if p.config.Diagnostic != nil {
		ctx = WithBudgetWaitObserver(ctx, p.config.Diagnostic)
	}
	releaseReader, err := p.config.Budget.Acquire(ctx, ResourceReaders, 1)
	if err != nil {
		return err
	}
	defer releaseReader()

	attempt.State = AttemptOpening
	reader, err := p.config.Factory.NewSplitReader(ctx, split)
	if err != nil {
		attempt.State = AttemptFailed
		return err
	}
	if reader == nil {
		attempt.State = AttemptFailed
		return fmt.Errorf("%w: nil reader for split %s", ErrInvalidSplit, split.SplitID)
	}
	defer func() {
		closeErr := reader.Close()
		if err == nil && closeErr != nil {
			attempt.State = AttemptFailed
			err = closeErr
		}
		// A split reader may discover row-group pruning and range/cache
		// counters only while consuming the file.  Aggregate those counters
		// after Close so the controller's diagnostics expose the real work.
		// Do not count an attempt that failed and may be retried; successful
		// attempts are the only source of completed-scan metrics.
		if err == nil && p.config.Diagnostic != nil {
			if provider, ok := reader.(SplitReaderDiagnosticProvider); ok {
				diagnostic := provider.ScanDiagnostic()
				p.config.Diagnostic.AddRowGroups(diagnostic.SelectedRowGroups, diagnostic.PrunedRowGroups, diagnostic.RetainedUncertainRowGroups)
				p.config.Diagnostic.AddPages(diagnostic.SelectedPages, diagnostic.PrunedPages, diagnostic.RetainedUncertainPages)
				p.config.Diagnostic.AddReadPathMetrics(diagnostic.RemoteRequests, diagnostic.RemoteBytes, diagnostic.Prefetches, diagnostic.CacheHits, diagnostic.CacheMisses, diagnostic.CacheEvictions, diagnostic.MetadataWorkers, diagnostic.MetadataThreshold)
			}
		}
	}()
	if err = reader.Open(ctx, split); err != nil {
		attempt.State = AttemptFailed
		return err
	}
	attempt.State = AttemptReading
	readRecorded := false
	for {
		releaseRemote, remoteErr := p.config.Budget.Acquire(ctx, ResourceRemoteRequests, 1)
		if remoteErr != nil {
			if p.config.Diagnostic != nil && errors.Is(ClassifyError(remoteErr), ErrResourceLimit) {
				p.config.Diagnostic.AddResourceLimit()
			}
			attempt.State = AttemptFailed
			return remoteErr
		}
		batch, nextErr := reader.Next(WithRemotePermitHeld(ctx))
		releaseRemote()
		if nextErr == io.EOF {
			attempt.State = AttemptSucceeded
			return nil
		}
		if nextErr != nil {
			attempt.State = AttemptFailed
			return nextErr
		}
		if batch.SplitID == "" {
			batch.SplitID = split.SplitID
		}
		if batch.SnapshotID == "" {
			batch.SnapshotID = split.SnapshotID
		}
		if batch.SplitID != split.SplitID || batch.SnapshotID != split.SnapshotID {
			attempt.State = AttemptFailed
			return fmt.Errorf("%w: batch from split %s", ErrSnapshotMismatch, split.SplitID)
		}
		releaseQueue, acquireErr := p.config.Budget.Acquire(ctx, ResourceQueuedBatches, 1)
		if acquireErr != nil {
			if p.config.Diagnostic != nil && errors.Is(ClassifyError(acquireErr), ErrResourceLimit) {
				p.config.Diagnostic.AddResourceLimit()
			}
			attempt.State = AttemptFailed
			return acquireErr
		}
		if p.config.Diagnostic != nil {
			p.config.Diagnostic.AddQueued(1)
		}
		var releaseBytes func()
		if batch.Bytes > 0 {
			releaseBytes, acquireErr = p.config.Budget.Acquire(ctx, ResourceBytes, batch.Bytes)
			if acquireErr != nil {
				releaseQueue()
				if p.config.Diagnostic != nil {
					p.config.Diagnostic.AddQueued(-1)
				}
				if p.config.Diagnostic != nil && errors.Is(ClassifyError(acquireErr), ErrResourceLimit) {
					p.config.Diagnostic.AddResourceLimit()
				}
				attempt.State = AttemptFailed
				return acquireErr
			}
		}
		// Mark ownership before invoking the consumer. A consumer error after
		// this point must fail closed rather than replaying the split.
		attempt.FirstBatchDelivered = true
		attempt.State = AttemptDelivered
		consumeErr := p.config.Consumer.Consume(ctx, batch)
		if releaseBytes != nil {
			releaseBytes()
		}
		releaseQueue()
		if p.config.Diagnostic != nil {
			p.config.Diagnostic.AddQueued(-1)
		}
		if consumeErr != nil {
			attempt.State = AttemptFailed
			return consumeErr
		}
		if p.config.Diagnostic != nil {
			if !readRecorded {
				p.config.Diagnostic.AddReadFile()
				readRecorded = true
			}
			p.config.Diagnostic.AddBatch(batch.Rows, batch.Bytes)
		}
	}
}
