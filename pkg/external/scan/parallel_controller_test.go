package scan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeSplitReader struct {
	mu       sync.Mutex
	batches  []ExternalBatch
	idx      int
	started  func()
	finished func()
	delay    time.Duration
}

func (r *fakeSplitReader) Open(context.Context, ScanSplit) error {
	if r.started != nil {
		r.started()
	}
	return nil
}
func (r *fakeSplitReader) Next(ctx context.Context) (ExternalBatch, error) {
	if r.delay > 0 {
		select {
		case <-ctx.Done():
			return ExternalBatch{}, ctx.Err()
		case <-time.After(r.delay):
		}
	}
	select {
	case <-ctx.Done():
		return ExternalBatch{}, ctx.Err()
	default:
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.idx >= len(r.batches) {
		return ExternalBatch{}, io.EOF
	}
	batch := r.batches[r.idx]
	r.idx++
	return batch, nil
}
func (r *fakeSplitReader) Close() error {
	if r.finished != nil {
		r.finished()
	}
	return nil
}

type fakeFactory struct{ readers map[string]*fakeSplitReader }

func (f fakeFactory) NewSplitReader(_ context.Context, split ScanSplit) (SplitReader, error) {
	return f.readers[split.SplitID], nil
}

type lateSplitAdmission struct {
	allow map[string]bool
}

func (a lateSplitAdmission) Wait(context.Context) error { return nil }
func (a lateSplitAdmission) Admit(split ScanSplit) bool { return a.allow[split.SplitID] }

func TestParallelControllerLateAdmissionOnlySkipsNotStartedSplits(t *testing.T) {
	splits := []ScanSplit{testSplit("admit-a"), testSplit("admit-b")}
	readers := map[string]*fakeSplitReader{
		splits[0].SplitID: {batches: []ExternalBatch{{SplitID: splits[0].SplitID, SnapshotID: splits[0].SnapshotID, Rows: "a"}}},
		splits[1].SplitID: {batches: []ExternalBatch{{SplitID: splits[1].SplitID, SnapshotID: splits[1].SnapshotID, Rows: "b"}}},
	}
	consumer := &collectingConsumer{}
	cfg := testControllerConfig(splits, fakeFactory{readers: readers}, consumer)
	cfg.Diagnostic = NewDiagnosticRecorder(cfg.Snapshot.SourceIdentity, cfg.Snapshot.SnapshotID)
	cfg.DynamicFilterAdmission = lateSplitAdmission{allow: map[string]bool{"admit-a": true}}
	controller, err := NewParallelController(cfg, 1)
	require.NoError(t, err)
	require.NoError(t, controller.Run(context.Background()))
	require.Equal(t, []string{"admit-a"}, consumer.ids)
	require.Equal(t, int64(1), cfg.Diagnostic.Snapshot().Pushdown.DynamicFilter.SkippedSplits)
}

type diagnosticSplitReader struct{ split ScanSplit }

func (r *diagnosticSplitReader) Open(context.Context, ScanSplit) error { return nil }
func (r *diagnosticSplitReader) Next(context.Context) (ExternalBatch, error) {
	return ExternalBatch{}, io.EOF
}
func (r *diagnosticSplitReader) Close() error { return nil }
func (r *diagnosticSplitReader) ScanDiagnostic() ScanDiagnostic {
	return ScanDiagnostic{SelectedRowGroups: 2, PrunedRowGroups: 1, RetainedUncertainRowGroups: 3}
}

type diagnosticSplitFactory struct{}

func (diagnosticSplitFactory) NewSplitReader(_ context.Context, split ScanSplit) (SplitReader, error) {
	return &diagnosticSplitReader{split: split}, nil
}

func TestParallelControllerAggregatesSplitReaderDiagnostics(t *testing.T) {
	split := testSplit("diagnostic")
	cfg := testControllerConfig([]ScanSplit{split}, diagnosticSplitFactory{}, &collectingConsumer{})
	cfg.Diagnostic = NewDiagnosticRecorder(cfg.Snapshot.SourceIdentity, cfg.Snapshot.SnapshotID)
	controller, err := NewParallelController(cfg, 1)
	require.NoError(t, err)
	require.NoError(t, controller.Run(context.Background()))
	diagnostic := cfg.Diagnostic.Snapshot()
	require.Equal(t, int64(2), diagnostic.SelectedRowGroups)
	require.Equal(t, int64(1), diagnostic.PrunedRowGroups)
	require.Equal(t, int64(3), diagnostic.RetainedUncertainRowGroups)
}

type collectingConsumer struct {
	mu  sync.Mutex
	ids []string
}

type cancellationPhaseReader struct {
	phase   string
	entered chan struct{}
	once    sync.Once
	closed  chan struct{}
}

func (r *cancellationPhaseReader) signal() {
	r.once.Do(func() { close(r.entered) })
}

func (r *cancellationPhaseReader) Open(ctx context.Context, _ ScanSplit) error {
	if r.phase == "open" {
		r.signal()
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (r *cancellationPhaseReader) Next(ctx context.Context) (ExternalBatch, error) {
	if r.phase == "read" || r.phase == "remote" {
		r.signal()
		<-ctx.Done()
		return ExternalBatch{}, ctx.Err()
	}
	if r.phase == "delivery" {
		return ExternalBatch{SplitID: "split-a", SnapshotID: "101", Rows: "row"}, nil
	}
	return ExternalBatch{}, io.EOF
}

func (r *cancellationPhaseReader) Close() error {
	if r.closed != nil {
		close(r.closed)
	}
	return nil
}

type cancellationPhaseFactory struct {
	readers map[string]*cancellationPhaseReader
}

func (f cancellationPhaseFactory) NewSplitReader(_ context.Context, split ScanSplit) (SplitReader, error) {
	return f.readers[split.SplitID], nil
}

type cancellationPhaseConsumer struct {
	entered chan struct{}
	once    sync.Once
}

func (c *cancellationPhaseConsumer) Consume(ctx context.Context, _ ExternalBatch) error {
	c.once.Do(func() { close(c.entered) })
	<-ctx.Done()
	return ctx.Err()
}

func runCancellationPhase(t *testing.T, controller *ParallelController, entered <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- controller.Run(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("cancellation phase did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) && !errors.Is(err, ErrCancelled) {
			t.Fatalf("controller error = %v, want cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("controller did not stop after cancellation")
	}
}

func (c *collectingConsumer) Consume(_ context.Context, batch ExternalBatch) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ids = append(c.ids, batch.SplitID)
	return nil
}

func testSplit(id string) ScanSplit {
	s := validSplit()
	s.SplitID = id
	s.ResultOwner = "owner-" + id
	s.Range = FileRange{Path: id + ".parquet"}
	return s
}

func testControllerConfig(splits []ScanSplit, factory SplitReaderFactory, consumer BatchConsumer) ControllerConfig {
	return ControllerConfig{
		Snapshot: PinnedSnapshotContext{SourceIdentity: splits[0].SourceIdentity, VirtualObjectID: 42, SchemaFingerprint: "schema-abc", SnapshotID: "101", ManifestList: "manifest-101"},
		Splits:   splits,
		Budget:   NewBudgetPair(Limits{Readers: 2, QueuedBatches: 4, Bytes: 1 << 20, RemoteRequests: 2}, Limits{Readers: 2, QueuedBatches: 4, Bytes: 1 << 20, RemoteRequests: 2}),
		Factory:  factory,
		Consumer: consumer,
	}
}

type flakySplitReader struct {
	err     error
	batches []ExternalBatch
	idx     int
}

func (r *flakySplitReader) Open(context.Context, ScanSplit) error { return nil }
func (r *flakySplitReader) Next(context.Context) (ExternalBatch, error) {
	if r.err != nil {
		err := r.err
		r.err = nil
		return ExternalBatch{}, err
	}
	if r.idx >= len(r.batches) {
		return ExternalBatch{}, io.EOF
	}
	batch := r.batches[r.idx]
	r.idx++
	return batch, nil
}
func (r *flakySplitReader) Close() error { return nil }

type retryFactory struct {
	mu      sync.Mutex
	created int
	reader  *flakySplitReader
}

func (f *retryFactory) NewSplitReader(context.Context, ScanSplit) (SplitReader, error) {
	f.mu.Lock()
	f.created++
	created := f.created
	f.mu.Unlock()
	// Each attempt gets a fresh reader instance, as a real connector would.
	initialErr := error(nil)
	if created == 1 {
		initialErr = f.reader.err
	}
	return &flakySplitReader{err: initialErr, batches: append([]ExternalBatch(nil), f.reader.batches...)}, nil
}

func TestParallelControllerRunsManySplitsWithUnorderedDelivery(t *testing.T) {
	var active, maxActive int
	var mu sync.Mutex
	started := func() {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
	}
	finished := func() { mu.Lock(); active--; mu.Unlock() }
	readers := map[string]*fakeSplitReader{}
	var splits []ScanSplit
	for i := 0; i < 2; i++ {
		id := "split-" + string(rune('a'+i))
		splits = append(splits, testSplit(id))
		readers[id] = &fakeSplitReader{batches: []ExternalBatch{{SplitID: id, SnapshotID: "101", Rows: []string{id}}}, started: started, finished: finished, delay: 20 * time.Millisecond}
	}
	consumer := &collectingConsumer{}
	cfg := testControllerConfig(splits, fakeFactory{readers: readers}, consumer)
	cfg.Diagnostic = NewDiagnosticRecorder(cfg.Snapshot.SourceIdentity, cfg.Snapshot.SnapshotID)
	controller, err := NewParallelController(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if maxActive != 2 {
		t.Fatalf("max active readers = %d, want 2", maxActive)
	}
	if len(consumer.ids) != 2 {
		t.Fatalf("delivered batches = %v, want 2", consumer.ids)
	}
	if controller.State() != StateSucceeded {
		t.Fatalf("state = %s, want succeeded", controller.State())
	}
	diagnostic := cfg.Diagnostic.Snapshot()
	if diagnostic.SelectedFiles != 2 || diagnostic.ReadFiles != 2 || diagnostic.Rows != 2 {
		t.Fatalf("unexpected work counters: %#v", diagnostic)
	}
	if diagnostic.ActiveWork != 0 || diagnostic.QueuedWork != 0 {
		t.Fatalf("work permits not drained: %#v", diagnostic)
	}
}

func TestParallelControllerEmptyPruningDoesNotOpenUnits(t *testing.T) {
	identity := validSplit().SourceIdentity
	diagnostic := NewDiagnosticRecorder(identity, "101")
	controller, err := NewParallelController(ControllerConfig{
		Snapshot:   PinnedSnapshotContext{SourceIdentity: identity, VirtualObjectID: 42, SchemaFingerprint: "schema-abc", SnapshotID: "101", ManifestList: "manifest-101"},
		Diagnostic: diagnostic,
	}, 2)
	require.NoError(t, err)
	require.NoError(t, controller.Run(context.Background()))
	snapshot := diagnostic.Snapshot()
	require.Equal(t, StateSucceeded, snapshot.FinalState)
	require.Equal(t, int64(0), snapshot.ReadFiles)
	require.Equal(t, int64(0), snapshot.ActiveWork)
	require.Equal(t, int64(0), snapshot.QueuedWork)
}

func TestParallelControllerDoesNotCreateWorkForZeroSplits(t *testing.T) {
	consumer := &collectingConsumer{}
	cfg := ControllerConfig{Snapshot: PinnedSnapshotContext{}, Splits: nil, Budget: NewBudgetPair(DefaultLimits(), DefaultLimits()), Factory: fakeFactory{readers: map[string]*fakeSplitReader{}}, Consumer: consumer}
	controller, err := NewParallelController(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if controller.State() != StateSucceeded {
		t.Fatalf("state = %s, want succeeded", controller.State())
	}
	if len(consumer.ids) != 0 {
		t.Fatalf("delivered batches = %v, want none", consumer.ids)
	}
}

func TestParallelControllerRejectsSnapshotMismatchBeforeDelivery(t *testing.T) {
	split := testSplit("bad")
	split.SnapshotID = "999"
	consumer := &collectingConsumer{}
	reader := &fakeSplitReader{batches: []ExternalBatch{{SplitID: split.SplitID, SnapshotID: split.SnapshotID, Rows: "must-not-deliver"}}}
	if _, err := NewParallelController(testControllerConfig([]ScanSplit{split}, fakeFactory{readers: map[string]*fakeSplitReader{split.SplitID: reader}}, consumer), 1); err == nil {
		t.Fatal("snapshot mismatch must fail before controller starts")
	}
	if len(consumer.ids) != 0 {
		t.Fatalf("consumer received %v after mismatch", consumer.ids)
	}
}

func TestParallelControllerCancellationClosesReaders(t *testing.T) {
	reader := &fakeSplitReader{batches: []ExternalBatch{{SplitID: "split-a", SnapshotID: "101", Rows: "row"}}}
	split := testSplit("split-a")
	consumer := &collectingConsumer{}
	controller, err := NewParallelController(testControllerConfig([]ScanSplit{split}, fakeFactory{readers: map[string]*fakeSplitReader{split.SplitID: reader}}, consumer), 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := controller.Run(ctx); err == nil {
		t.Fatal("cancelled controller must fail")
	}
	if controller.State() != StateCancelled {
		t.Fatalf("state = %s, want cancelled", controller.State())
	}
}

func TestParallelControllerCancellationCoversPlanningAdmissionOpenReadDeliveryAndRemoteRequest(t *testing.T) {
	t.Run("planning", func(t *testing.T) {
		split := testSplit("planning")
		reader := &cancellationPhaseReader{phase: "read", entered: make(chan struct{}), closed: make(chan struct{})}
		controller, err := NewParallelController(testControllerConfig([]ScanSplit{split}, cancellationPhaseFactory{readers: map[string]*cancellationPhaseReader{split.SplitID: reader}}, &collectingConsumer{}), 1)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = controller.Run(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("admission", func(t *testing.T) {
		splits := []ScanSplit{testSplit("split-a"), testSplit("split-b")}
		first := &cancellationPhaseReader{phase: "read", entered: make(chan struct{}), closed: make(chan struct{})}
		second := &cancellationPhaseReader{phase: "eof", entered: make(chan struct{}), closed: make(chan struct{})}
		cfg := testControllerConfig(splits, cancellationPhaseFactory{readers: map[string]*cancellationPhaseReader{"split-a": first, "split-b": second}}, &collectingConsumer{})
		cfg.Budget = NewBudgetPair(Limits{Readers: 1, QueuedBatches: 1, Bytes: 1 << 20, RemoteRequests: 2}, Limits{Readers: 1, QueuedBatches: 1, Bytes: 1 << 20, RemoteRequests: 2})
		controller, err := NewParallelController(cfg, 2)
		require.NoError(t, err)
		runCancellationPhase(t, controller, first.entered)
		select {
		case <-second.entered:
			t.Fatal("second reader opened while reader admission was blocked")
		default:
		}
	})

	for _, phase := range []string{"open", "read"} {
		t.Run(phase, func(t *testing.T) {
			split := testSplit("split-a")
			reader := &cancellationPhaseReader{phase: phase, entered: make(chan struct{}), closed: make(chan struct{})}
			cfg := testControllerConfig([]ScanSplit{split}, cancellationPhaseFactory{readers: map[string]*cancellationPhaseReader{split.SplitID: reader}}, &collectingConsumer{})
			controller, err := NewParallelController(cfg, 1)
			require.NoError(t, err)
			runCancellationPhase(t, controller, reader.entered)
		})
	}

	t.Run("blocked delivery", func(t *testing.T) {
		split := testSplit("split-a")
		reader := &cancellationPhaseReader{phase: "delivery", entered: make(chan struct{}), closed: make(chan struct{})}
		consumer := &cancellationPhaseConsumer{entered: make(chan struct{})}
		cfg := testControllerConfig([]ScanSplit{split}, cancellationPhaseFactory{readers: map[string]*cancellationPhaseReader{split.SplitID: reader}}, consumer)
		controller, err := NewParallelController(cfg, 1)
		require.NoError(t, err)
		runCancellationPhase(t, controller, consumer.entered)
	})

	t.Run("remote request", func(t *testing.T) {
		splits := []ScanSplit{testSplit("split-a"), testSplit("split-b")}
		readers := map[string]*cancellationPhaseReader{
			"split-a": {phase: "remote", entered: make(chan struct{}), closed: make(chan struct{})},
			"split-b": {phase: "remote", entered: make(chan struct{}), closed: make(chan struct{})},
		}
		cfg := testControllerConfig(splits, cancellationPhaseFactory{readers: readers}, &collectingConsumer{})
		cfg.Budget = NewBudgetPair(Limits{Readers: 2, QueuedBatches: 1, Bytes: 1 << 20, RemoteRequests: 1}, Limits{Readers: 2, QueuedBatches: 1, Bytes: 1 << 20, RemoteRequests: 1})
		controller, err := NewParallelController(cfg, 2)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- controller.Run(ctx) }()
		select {
		case <-readers["split-a"].entered:
		case <-readers["split-b"].entered:
		case <-time.After(time.Second):
			t.Fatal("remote request phase did not start")
		}
		cancel()
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(time.Second):
			t.Fatal("controller did not stop after remote-request cancellation")
		}
	})
}

func TestParallelControllerRejectsSchemaMismatchBeforeReaderOpen(t *testing.T) {
	split := testSplit("schema-bad")
	split.SchemaFingerprint = "schema-new"
	consumer := &collectingConsumer{}
	readerOpened := false
	reader := &fakeSplitReader{started: func() { readerOpened = true }}
	_, err := NewParallelController(testControllerConfig([]ScanSplit{split}, fakeFactory{readers: map[string]*fakeSplitReader{split.SplitID: reader}}, consumer), 1)
	if err == nil {
		t.Fatal("schema mismatch must fail before controller starts")
	}
	if readerOpened {
		t.Fatal("reader opened after schema mismatch")
	}
}

func TestParallelControllerRejectsIdentityMismatchBeforeReaderOpen(t *testing.T) {
	split := testSplit("identity-bad")
	split.SourceIdentity.Table = "other"
	consumer := &collectingConsumer{}
	readerOpened := false
	reader := &fakeSplitReader{started: func() { readerOpened = true }}
	cfg := testControllerConfig([]ScanSplit{split}, fakeFactory{readers: map[string]*fakeSplitReader{split.SplitID: reader}}, consumer)
	cfg.Snapshot.SourceIdentity = validSplit().SourceIdentity
	_, err := NewParallelController(cfg, 1)
	if err == nil {
		t.Fatal("identity mismatch must fail before controller starts")
	}
	if readerOpened {
		t.Fatal("reader opened after identity mismatch")
	}
}

func TestParallelControllerRetriesTransientBeforeFirstBatch(t *testing.T) {
	split := testSplit("retry")
	consumer := &collectingConsumer{}
	factory := &retryFactory{reader: &flakySplitReader{
		err:     fmt.Errorf("temporary object-store outage: %w", ErrTransient),
		batches: []ExternalBatch{{SplitID: split.SplitID, SnapshotID: split.SnapshotID, Rows: "row"}},
	}}
	cfg := testControllerConfig([]ScanSplit{split}, factory, consumer)
	cfg.MaxAttempts = 2
	cfg.Diagnostic = NewDiagnosticRecorder(cfg.Snapshot.SourceIdentity, cfg.Snapshot.SnapshotID)
	controller, err := NewParallelController(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if factory.created != 2 {
		t.Fatalf("created readers = %d, want 2", factory.created)
	}
	if len(consumer.ids) != 1 || consumer.ids[0] != split.SplitID {
		t.Fatalf("delivered batches = %v, want one retry result", consumer.ids)
	}
	if got := cfg.Diagnostic.Snapshot().Retries; got != 1 {
		t.Fatalf("retries = %d, want 1", got)
	}
}

type alwaysTransientFactory struct {
	created int
}

type alwaysTransientReader struct{}

func (f *alwaysTransientFactory) NewSplitReader(context.Context, ScanSplit) (SplitReader, error) {
	f.created++
	return alwaysTransientReader{}, nil
}

func (alwaysTransientReader) Open(context.Context, ScanSplit) error { return nil }
func (alwaysTransientReader) Next(context.Context) (ExternalBatch, error) {
	return ExternalBatch{}, fmt.Errorf("temporary page read failure: %w", ErrTransient)
}
func (alwaysTransientReader) Close() error { return nil }

func TestParallelControllerRetriesTransientUntilExhausted(t *testing.T) {
	split := testSplit("retry-exhausted")
	consumer := &collectingConsumer{}
	factory := &alwaysTransientFactory{}
	cfg := testControllerConfig([]ScanSplit{split}, factory, consumer)
	cfg.MaxAttempts = 2
	controller, err := NewParallelController(cfg, 1)
	require.NoError(t, err)
	err = controller.Run(context.Background())
	require.ErrorIs(t, err, ErrTransient)
	require.Equal(t, 2, factory.created)
	require.Empty(t, consumer.ids)
	require.Equal(t, int64(0), cfg.Budget.Used(ResourceReaders))
}

func TestParallelControllerDoesNotRetryAfterDelivery(t *testing.T) {
	split := testSplit("post-delivery")
	consumer := &collectingConsumer{}
	factory := &postDeliveryFailureFactory{split: split}
	cfg := testControllerConfig([]ScanSplit{split}, factory, consumer)
	cfg.MaxAttempts = 2
	controller, err := NewParallelController(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err == nil {
		t.Fatal("post-delivery failure must fail closed")
	}
	if factory.created != 1 {
		t.Fatalf("created readers = %d, want no replay after delivery", factory.created)
	}
	if len(consumer.ids) != 1 {
		t.Fatalf("delivered batches = %v, want exactly one", consumer.ids)
	}
}

func TestParallelControllerEnforcesBatchBytesBudget(t *testing.T) {
	split := testSplit("bytes")
	consumer := &collectingConsumer{}
	reader := &fakeSplitReader{batches: []ExternalBatch{{
		SplitID: split.SplitID, SnapshotID: split.SnapshotID, Rows: "row", Bytes: 3,
	}}}
	cfg := testControllerConfig([]ScanSplit{split}, fakeFactory{readers: map[string]*fakeSplitReader{split.SplitID: reader}}, consumer)
	cfg.Budget = NewBudgetPair(
		Limits{Readers: 1, QueuedBatches: 1, Bytes: 2, RemoteRequests: 1},
		Limits{Readers: 1, QueuedBatches: 1, Bytes: 2, RemoteRequests: 1},
	)
	cfg.Diagnostic = NewDiagnosticRecorder(cfg.Snapshot.SourceIdentity, cfg.Snapshot.SnapshotID)
	controller, err := NewParallelController(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err == nil {
		t.Fatal("batch larger than bytes budget must fail")
	}
	if len(consumer.ids) != 0 {
		t.Fatalf("consumer received %v after bytes admission failure", consumer.ids)
	}
	if got := cfg.Diagnostic.Snapshot().ResourceLimitEvents; got != 1 {
		t.Fatalf("resource limit events = %d, want 1", got)
	}
	if got := cfg.Budget.Used(ResourceBytes); got != 0 {
		t.Fatalf("query bytes still held: %d", got)
	}
}

func TestParallelControllerRecordsBackpressureWhenReaderBudgetIsContended(t *testing.T) {
	splits := []ScanSplit{testSplit("wait-a"), testSplit("wait-b")}
	readers := map[string]*fakeSplitReader{
		splits[0].SplitID: {batches: []ExternalBatch{{SplitID: splits[0].SplitID, SnapshotID: splits[0].SnapshotID, Rows: []string{"a"}}}, delay: 20 * time.Millisecond},
		splits[1].SplitID: {batches: []ExternalBatch{{SplitID: splits[1].SplitID, SnapshotID: splits[1].SnapshotID, Rows: []string{"b"}}}, delay: 20 * time.Millisecond},
	}
	cfg := testControllerConfig(splits, fakeFactory{readers: readers}, &collectingConsumer{})
	cfg.Budget = NewBudgetPair(
		Limits{Readers: 1, QueuedBatches: 1, Bytes: 1 << 20, RemoteRequests: 1},
		Limits{Readers: 1, QueuedBatches: 1, Bytes: 1 << 20, RemoteRequests: 1},
	)
	cfg.Diagnostic = NewDiagnosticRecorder(cfg.Snapshot.SourceIdentity, cfg.Snapshot.SnapshotID)
	controller, err := NewParallelController(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := cfg.Diagnostic.Snapshot().BackpressureEvents; got == 0 {
		t.Fatal("expected a backpressure event while reader budget was contended")
	}
}

type postDeliveryFailureFactory struct {
	split   ScanSplit
	created int
}

func (f *postDeliveryFailureFactory) NewSplitReader(context.Context, ScanSplit) (SplitReader, error) {
	f.created++
	return &postDeliveryFailureReader{split: f.split}, nil
}

type postDeliveryFailureReader struct {
	split ScanSplit
	step  int
}

func (r *postDeliveryFailureReader) Open(context.Context, ScanSplit) error { return nil }
func (r *postDeliveryFailureReader) Next(context.Context) (ExternalBatch, error) {
	r.step++
	if r.step == 1 {
		return ExternalBatch{SplitID: r.split.SplitID, SnapshotID: r.split.SnapshotID, Rows: "row"}, nil
	}
	return ExternalBatch{}, fmt.Errorf("read after delivery: %w", ErrTransient)
}
func (r *postDeliveryFailureReader) Close() error { return nil }
