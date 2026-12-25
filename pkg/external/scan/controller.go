package scan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

// SplitReader owns one validated ScanSplit. It must not reload Catalog metadata
// or substitute a newer Snapshot while reading.
type SplitReader interface {
	Open(context.Context, ScanSplit) error
	Next(context.Context) (ExternalBatch, error)
	Close() error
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
		controller.config.Diagnostic.SetConcurrency(int64(maxWorkers))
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
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	jobs := make(chan ScanSplit)
	var workers sync.WaitGroup
	var firstErr error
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
				if err := p.runSplit(ctx, split); err != nil {
					recordErr(err)
					return
				}
			}
		}
	}
	workers.Add(p.maxWorkers)
	for i := 0; i < p.maxWorkers; i++ {
		go worker()
	}
produce:
	for _, split := range p.config.Splits {
		select {
		case <-ctx.Done():
			break produce
		case jobs <- split:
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
	if err := parent.Err(); err != nil {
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
	releaseReader, err := p.config.Budget.Acquire(ctx, ResourceReaders, 1)
	if err != nil {
		return err
	}
	defer releaseReader()
	reader, err := p.config.Factory.NewSplitReader(ctx, split)
	if err != nil {
		return err
	}
	if reader == nil {
		return fmt.Errorf("%w: nil reader for split %s", ErrInvalidSplit, split.SplitID)
	}
	defer func() {
		closeErr := reader.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	if err = reader.Open(ctx, split); err != nil {
		return err
	}
	for {
		batch, nextErr := reader.Next(ctx)
		if nextErr == io.EOF {
			return nil
		}
		if nextErr != nil {
			return nextErr
		}
		if batch.SplitID == "" {
			batch.SplitID = split.SplitID
		}
		if batch.SnapshotID == "" {
			batch.SnapshotID = split.SnapshotID
		}
		if batch.SplitID != split.SplitID || batch.SnapshotID != split.SnapshotID {
			return fmt.Errorf("%w: batch from split %s", ErrSnapshotMismatch, split.SplitID)
		}
		releaseQueue, acquireErr := p.config.Budget.Acquire(ctx, ResourceQueuedBatches, 1)
		if acquireErr != nil {
			return acquireErr
		}
		consumeErr := p.config.Consumer.Consume(ctx, batch)
		releaseQueue()
		if consumeErr != nil {
			return consumeErr
		}
	}
}
