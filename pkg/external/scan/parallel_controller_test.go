package scan

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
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

type collectingConsumer struct {
	mu  sync.Mutex
	ids []string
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
		readers[id] = &fakeSplitReader{batches: []ExternalBatch{{SplitID: id, SnapshotID: "101", Rows: id}}, started: started, finished: finished, delay: 20 * time.Millisecond}
	}
	consumer := &collectingConsumer{}
	controller, err := NewParallelController(testControllerConfig(splits, fakeFactory{readers: readers}, consumer), 2)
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

type retrySplitReader struct {
	mu         sync.Mutex
	attempt    int
	failBefore bool
	failAfter  bool
	delivered  bool
	closeCount *int
	closeMu    *sync.Mutex
}

func (r *retrySplitReader) Open(context.Context, ScanSplit) error { return nil }
func (r *retrySplitReader) Next(ctx context.Context) (ExternalBatch, error) {
	select {
	case <-ctx.Done():
		return ExternalBatch{}, ctx.Err()
	default:
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failBefore && !r.delivered {
		r.failBefore = false
		return ExternalBatch{}, ErrTransient
	}
	if !r.delivered {
		r.delivered = true
		return ExternalBatch{SplitID: "split-a", SnapshotID: "101", Rows: "row"}, nil
	}
	if r.failAfter {
		return ExternalBatch{}, ErrTransient
	}
	return ExternalBatch{}, io.EOF
}
func (r *retrySplitReader) Close() error {
	if r.closeCount != nil {
		r.closeMu.Lock()
		*r.closeCount++
		r.closeMu.Unlock()
	}
	return nil
}

type retryFactory struct {
	mu         sync.Mutex
	created    int
	failBefore bool
	failAfter  bool
	closeCount int
}

func (f *retryFactory) NewSplitReader(context.Context, ScanSplit) (SplitReader, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created++
	return &retrySplitReader{failBefore: f.failBefore && f.created == 1, failAfter: f.failAfter, closeCount: &f.closeCount, closeMu: &f.mu}, nil
}

func TestParallelControllerRetriesTransientFailureBeforeFirstBatch(t *testing.T) {
	split := testSplit("split-a")
	factory := &retryFactory{failBefore: true}
	consumer := &collectingConsumer{}
	cfg := testControllerConfig([]ScanSplit{split}, factory, consumer)
	cfg.MaxRetries = 1
	controller, err := NewParallelController(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if factory.created != 2 {
		t.Fatalf("reader attempts = %d, want 2", factory.created)
	}
	if len(consumer.ids) != 1 {
		t.Fatalf("delivered batches = %v, want one", consumer.ids)
	}
}

func TestParallelControllerFailsClosedAfterBatchDelivery(t *testing.T) {
	split := testSplit("split-a")
	factory := &retryFactory{failAfter: true}
	consumer := &collectingConsumer{}
	cfg := testControllerConfig([]ScanSplit{split}, factory, consumer)
	cfg.MaxRetries = 2
	controller, err := NewParallelController(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.Run(context.Background()); err == nil {
		t.Fatal("post-delivery failure must fail closed")
	}
	if controller.State() != StateFailed {
		t.Fatalf("state = %s, want failed", controller.State())
	}
	if factory.created != 1 {
		t.Fatalf("reader attempts = %d, want no replay after delivery", factory.created)
	}
	if len(consumer.ids) != 1 {
		t.Fatalf("delivered batches = %v, want one before terminal error", consumer.ids)
	}
}

type blockingConsumer struct{ started chan struct{} }

func (c blockingConsumer) Consume(ctx context.Context, _ ExternalBatch) error {
	close(c.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestParallelControllerCancellationDuringDeliveryReleasesReader(t *testing.T) {
	split := testSplit("split-a")
	closed := make(chan struct{})
	factory := fakeFactory{readers: map[string]*fakeSplitReader{"split-a": {batches: []ExternalBatch{{SplitID: "split-a", SnapshotID: "101", Rows: "row"}}, finished: func() { close(closed) }}}}
	consumer := blockingConsumer{started: make(chan struct{})}
	cfg := testControllerConfig([]ScanSplit{split}, factory, consumer)
	controller, err := NewParallelController(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- controller.Run(ctx) }()
	<-consumer.started
	cancel()
	if err := <-done; err == nil {
		t.Fatal("delivery cancellation must fail")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("reader was not closed")
	}
	if controller.State() != StateFailed && controller.State() != StateCancelled {
		t.Fatalf("state = %s, want terminal failure/cancel", controller.State())
	}
}
