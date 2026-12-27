// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package external contains the narrow in-process seam used by External Tables.
package external

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
)

// ErrCapabilityDisabled is returned before an external scan when the optional
// Lake Capability has not been enabled by the embedding TiDB instance.
var ErrCapabilityDisabled = errors.New("lake capability is disabled")

// ErrProviderNotRegistered is returned instead of silently returning an empty
// result when a table has no connector/provider installed.
var ErrProviderNotRegistered = errors.New("external table provider is not registered")

// ErrPinnedProviderNotSupported is returned instead of silently falling back
// to an unpinned reader when a Catalog-native plan reaches a legacy provider.
var ErrPinnedProviderNotSupported = errors.New("external provider does not support pinned object context")

var lakeCapability atomic.Bool

// SetLakeCapabilityEnabled enables or disables External Table scans for the
// current process. The capability is disabled by default and is deliberately
// process-local for this first vertical slice; a server configuration seam can
// replace it without changing the TableProvider interface.
func SetLakeCapabilityEnabled(enabled bool) {
	lakeCapability.Store(enabled)
}

// LakeCapabilityEnabled reports whether External Table scans are enabled.
func LakeCapabilityEnabled() bool {
	return lakeCapability.Load()
}

// ColumnarBatch is an optional source-neutral columnar representation.  It
// deliberately stores TiDB Datums rather than Arrow values so the common
// external package does not depend on a connector implementation.  Consumers
// that only understand Rows can call MaterializeRows once; columnar-aware
// consumers may keep the buffers column-oriented until release.
type ColumnarBatch struct {
	RowCount   int
	Columns    [][]types.Datum
	Projection []int
	Bytes      int64

	mu       sync.Mutex
	rows     [][]types.Datum
	released bool
}

// MaterializeRows creates a stable row view exactly once.  The returned view
// aliases the batch-owned Datum values and is invalid after Release.
func (b *ColumnarBatch) MaterializeRows() ([][]types.Datum, error) {
	if b == nil {
		return nil, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return nil, errors.New("columnar batch has been released")
	}
	if b.rows != nil {
		return b.rows, nil
	}
	if b.RowCount < 0 {
		return nil, errors.New("columnar batch has negative row count")
	}
	rows := make([][]types.Datum, b.RowCount)
	for row := 0; row < b.RowCount; row++ {
		rows[row] = make([]types.Datum, len(b.Columns))
		for column, values := range b.Columns {
			if row >= len(values) {
				return nil, fmt.Errorf("columnar batch column %d has %d rows, want %d", column, len(values), b.RowCount)
			}
			rows[row][column] = values[row]
		}
	}
	b.rows = rows
	return rows, nil
}

// Release drops owned buffers and prevents future materialization.
func (b *ColumnarBatch) Release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.Columns = nil
	b.Projection = nil
	b.rows = nil
	b.released = true
	b.mu.Unlock()
}

// ExternalBatch is the TiDB-owned batch contract at the External Source seam.
// Rows remains the compatibility representation; Columnar may be populated by
// an opt-in connector/decoder and materialized only by row-oriented consumers.
type ExternalBatch struct {
	SplitID    string
	SnapshotID string
	Rows       [][]types.Datum
	Columnar   *ColumnarBatch
	Bytes      int64
	released   bool
}

// MaterializeRows returns the existing row view or creates it from Columnar.
func (b *ExternalBatch) MaterializeRows() ([][]types.Datum, error) {
	if b == nil {
		return nil, nil
	}
	if b.released {
		return nil, errors.New("external batch has been released")
	}
	if b.Rows != nil {
		return b.Rows, nil
	}
	if b.Columnar == nil {
		return nil, nil
	}
	rows, err := b.Columnar.MaterializeRows()
	if err != nil {
		return nil, err
	}
	b.Rows = rows
	return rows, nil
}

// Release releases optional columnar ownership.  Row-only batches are no-op.
func (b *ExternalBatch) Release() {
	if b == nil {
		return
	}
	if b.Columnar != nil {
		b.Columnar.Release()
	}
	b.Rows = nil
	b.Columnar = nil
	b.released = true
}

// BatchReader reads one external scan. Implementations must return io.EOF only
// after all rows have been delivered and must honor context cancellation.
type BatchReader interface {
	Open(context.Context) error
	Next(context.Context) (ExternalBatch, error)
	Close() error
}

// TableProvider resolves one External Table and creates its scan reader.
type TableProvider interface {
	NewReader(context.Context, *model.TableInfo) (BatchReader, error)
}

// PinnedTableProvider is an optional execution seam for Catalog-native plans.
// A provider implementing it must build a reader from the immutable
// ExternalObjectContext and must not reload a different Catalog snapshot.
type PinnedTableProvider interface {
	NewReaderWithContext(context.Context, ExternalObjectContext) (BatchReader, error)
}

// ErrPushdownProviderNotSupported indicates that a connector has not opted
// into the P3 request/negotiation seam. Callers must not silently reload a
// different Catalog snapshot to emulate pushdown.
var ErrPushdownProviderNotSupported = errors.New("external provider does not support filter pushdown")

// CapabilityProvider publishes statement-scoped connector capabilities using
// the already pinned object context. It must not perform a second Catalog
// lookup for a newer Snapshot.
type CapabilityProvider interface {
	Capabilities(context.Context, ExternalObjectContext) (CapabilitySet, error)
}

// PushdownTableProvider consumes one negotiated request and the immutable
// object context. The provider owns source-side operations; TiDB retains the
// complete residual filter in NegotiatedPushdown.
type PushdownTableProvider interface {
	NewReaderWithPushdown(context.Context, ExternalObjectContext, NegotiatedPushdown) (BatchReader, error)
}

// RowCountProvider optionally answers an exact COUNT(*) from the immutable
// statement snapshot.  The bool is false when connector metadata cannot prove
// an exact value (for example, when delete files are present); callers must
// then fall back to the regular scan path.
type RowCountProvider interface {
	RowCount(context.Context, ExternalObjectContext) (count int64, exact bool, err error)
}

// MetadataRowCountReader exposes a count obtained without opening data files.
// ExternalTableReaderExec consumes it as one aggregate partial row while the
// connector remains free to use its own metadata implementation.
type MetadataRowCountReader interface {
	MetadataRowCount() (count int64, exact bool)
}

// ParallelPushdownScanPlanProvider preserves bounded split execution while
// applying the negotiated request to each connector-owned split reader.
type ParallelPushdownScanPlanProvider interface {
	PlanParallelScanWithPushdown(context.Context, ExternalObjectContext, NegotiatedPushdown) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error)
}

// ScanSplit aliases the connector-neutral split contract for executor callers.
type ScanSplit = externalscan.ScanSplit

// ScanSplitReader is the adapter seam used by the bounded Scan Controller.
type ScanSplitReader = externalscan.SplitReader

// ScanSplitReaderFactory creates one reader for a validated split.
type ScanSplitReaderFactory = externalscan.SplitReaderFactory

// ScanDiagnosticProvider exposes a redacted runtime summary for EXPLAIN and
// InfoSchema surfaces.
type ScanDiagnosticProvider interface {
	ScanDiagnostic() externalscan.ScanDiagnostic
}

// ParallelScanPlanProvider exposes a bounded, connector-neutral split plan for
// a pinned Catalog context. Provider-specific metadata and file readers stay
// behind this seam.
type ParallelScanPlanProvider interface {
	PlanParallelScan(context.Context, ExternalObjectContext) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error)
}

// NewQueryBudget creates a statement budget against the shared Lake-instance
// runtime. Session/executor callers provide only query-local overrides.
func NewQueryBudget(limits externalscan.Limits) *externalscan.BudgetPair {
	return externalscan.DefaultRuntime().NewQueryBudgetWithLimits(limits)
}

type ScanDiagnostic = externalscan.ScanDiagnostic
type PushdownDiagnostic = externalscan.PushdownDiagnostic

var scanDiagnostics sync.Map // map[int64]ScanDiagnostic

func SetScanDiagnostic(tableID int64, diagnostic ScanDiagnostic) {
	scanDiagnostics.Store(tableID, diagnostic)
}
func LastScanDiagnostic(tableID int64) (ScanDiagnostic, bool) {
	value, ok := scanDiagnostics.Load(tableID)
	if !ok {
		return ScanDiagnostic{}, false
	}
	return value.(ScanDiagnostic), true
}
func SnapshotScanDiagnostics() map[int64]ScanDiagnostic {
	result := make(map[int64]ScanDiagnostic)
	scanDiagnostics.Range(func(key, value any) bool {
		id, ok := key.(int64)
		if !ok {
			return true
		}
		entry, ok := value.(ScanDiagnostic)
		if ok {
			result[id] = entry
		}
		return true
	})
	return result
}

// ConnectorFactory creates a provider from server-side connector/profile
// configuration. It is the runtime seam used by real TiDB instances; the
// table-ID registry remains available for deterministic tests.
type ConnectorFactory func(context.Context, *model.TableInfo) (TableProvider, error)

// ExternalIdentity names a Catalog table without embedding endpoint or secret
// values in SQL or TableInfo.
type ExternalIdentity struct {
	Connector         string
	CatalogProfile    string
	Namespace         string
	Table             string
	CredentialProfile string
}

// SchemaProvider is implemented by providers whose Catalog schema is
// authoritative during registration.
type SchemaProvider interface {
	Schema(context.Context, ExternalIdentity) ([]*model.ColumnInfo, error)
}

var providers sync.Map             // map[int64]TableProvider
var identityProviders sync.Map     // map[string]TableProvider
var connectorFactories sync.Map    // map[string]ConnectorFactory
var connectorExplainNames sync.Map // map[string]string

// ScanMetrics summarizes the work performed by one External Table scan.
// Providers may report file counts while the TiDB executor fills rows/bytes.
type ScanMetrics struct {
	CatalogName                string
	SchemaID                   int
	SchemaFingerprint          string
	RefreshStatus              string
	SnapshotID                 int64
	SelectedFiles              int64
	PrunedFiles                int64
	ReadFiles                  int64
	Rows                       int64
	Bytes                      int64
	SelectedRowGroups          int64
	PrunedRowGroups            int64
	RetainedUncertainRowGroups int64
	Fallbacks                  map[string]int64
	PushedDown                 string
	Residual                   string
	RemoteRequests             int64
	RemoteBytes                int64
	Prefetches                 int64
	CacheHits                  int64
	CacheMisses                int64
	CacheEvictions             int64
	MetadataWorkers            int64
	MetadataThreshold          int64
}

// ScanPhase identifies a phase of an external scan. The phase names are kept
// source-neutral so connectors can publish the same runtime vocabulary.
type ScanPhase string

const (
	ScanPhaseCatalog       ScanPhase = "catalog"
	ScanPhaseManifest      ScanPhase = "manifest"
	ScanPhasePrune         ScanPhase = "prune"
	ScanPhaseFooter        ScanPhase = "footer"
	ScanPhaseRowGroupPrune ScanPhase = "row_group_prune"
	ScanPhaseRead          ScanPhase = "read"
	ScanPhaseDecode        ScanPhase = "decode"
	ScanPhaseConvert       ScanPhase = "convert"
	ScanPhaseFirstBatch    ScanPhase = "first_batch"
	ScanPhaseClose         ScanPhase = "close"
)

// ScanRuntimeStats contains phase-level timings and counters for one external
// scan. The executor owns the end-to-end BasicRuntimeStats; these fields are
// rendered as the native-style external_task runtime group.
type ScanRuntimeStats struct {
	SourceCatalogUUID          string
	SourceNamespace            string
	SourceTable                string
	SnapshotID                 string
	Catalog                    time.Duration
	Manifest                   time.Duration
	Prune                      time.Duration
	Footer                     time.Duration
	RowGroupPrune              time.Duration
	Read                       time.Duration
	Decode                     time.Duration
	Convert                    time.Duration
	FirstBatch                 time.Duration
	Close                      time.Duration
	Rows                       int64
	Bytes                      int64
	SelectedFiles              int64
	PrunedFiles                int64
	ReadFiles                  int64
	SelectedRowGroups          int64
	PrunedRowGroups            int64
	RetainedUncertainRowGroups int64
	Retries                    int64
	SplitCount                 int64
	Concurrency                int64
	Cancellation               bool
	BackpressureEvents         int64
	ResourceLimitEvents        int64
	FinalState                 string
}

// ScanRuntimeRecorder is an optional instrumentation sink passed through the
// connector context. Existing connectors need not implement it.
type ScanRuntimeRecorder interface {
	RecordPhase(ScanPhase, time.Duration)
	RecordRetry()
}

type scanRuntimeRecorderKey struct{}

// WithScanRuntimeRecorder attaches a runtime recorder to a connector context.
func WithScanRuntimeRecorder(ctx context.Context, recorder ScanRuntimeRecorder) context.Context {
	if recorder == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, scanRuntimeRecorderKey{}, recorder)
}

// RecordScanPhase records a phase if the caller is running under an
// instrumented external scan. It is deliberately a no-op for ordinary
// connectors and tests.
func RecordScanPhase(ctx context.Context, phase ScanPhase, elapsed time.Duration) {
	if ctx == nil {
		return
	}
	if recorder, ok := ctx.Value(scanRuntimeRecorderKey{}).(ScanRuntimeRecorder); ok {
		recorder.RecordPhase(phase, elapsed)
	}
}

// RecordScanRetry records one bounded retry when instrumentation is enabled.
func RecordScanRetry(ctx context.Context) {
	if ctx == nil {
		return
	}
	if recorder, ok := ctx.Value(scanRuntimeRecorderKey{}).(ScanRuntimeRecorder); ok {
		recorder.RecordRetry()
	}
}

// ScanMetricsProvider is an optional reader interface for source-specific
// file metrics. Row and byte counts are still recorded by the executor.
type ScanMetricsProvider interface {
	ScanMetrics() ScanMetrics
}

// ScanPlanProvider exposes static pushdown/residual decisions for EXPLAIN.
// Runtime file and row counters remain owned by ScanMetricsProvider.
type ScanPlanProvider interface {
	ScanPlan() ScanMetrics
}

// StaticScanPlan returns provider-declared scan decisions without opening a
// reader. It is intentionally optional so EXPLAIN remains side-effect free.
func StaticScanPlan(tableID int64) (ScanMetrics, bool) {
	value, ok := providers.Load(tableID)
	if !ok {
		return ScanMetrics{}, false
	}
	provider, ok := value.(ScanPlanProvider)
	if !ok {
		return ScanMetrics{}, false
	}
	return provider.ScanPlan(), true
}

var scanMetrics sync.Map // map[int64]ScanMetrics

// SetScanMetrics publishes the latest metrics for a table ID.
func SetScanMetrics(tableID int64, metrics ScanMetrics) {
	metrics.Fallbacks = cloneScanCounters(metrics.Fallbacks)
	scanMetrics.Store(tableID, metrics)
}

// LastScanMetrics returns the latest metrics published for a table ID.
func LastScanMetrics(tableID int64) (ScanMetrics, bool) {
	value, ok := scanMetrics.Load(tableID)
	if !ok {
		return ScanMetrics{}, false
	}
	metrics := value.(ScanMetrics)
	metrics.Fallbacks = cloneScanCounters(metrics.Fallbacks)
	return metrics, true
}

// ResetScanMetrics removes the latest metrics for a table ID.
func ResetScanMetrics(tableID int64) {
	scanMetrics.Delete(tableID)
}

// SnapshotScanMetrics returns a point-in-time copy of the latest metrics for
// every external table that has completed a scan.
func SnapshotScanMetrics() map[int64]ScanMetrics {
	metrics := make(map[int64]ScanMetrics)
	scanMetrics.Range(func(key, value any) bool {
		tableID, ok := key.(int64)
		if !ok {
			return true
		}
		entry, ok := value.(ScanMetrics)
		if ok {
			entry.Fallbacks = cloneScanCounters(entry.Fallbacks)
			metrics[tableID] = entry
		}
		return true
	})
	return metrics
}

func cloneScanCounters(source map[string]int64) map[string]int64 {
	if source == nil {
		return nil
	}
	result := make(map[string]int64, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

// RegisterProvider installs a provider for a table ID. It is intentionally
// process-local for the first mock vertical slice.
func RegisterProvider(tableID int64, provider TableProvider) {
	providers.Store(tableID, provider)
}

// UnregisterProvider removes a process-local provider.
func UnregisterProvider(tableID int64) {
	providers.Delete(tableID)
}

// RegisterConnector installs a server-side factory used when a table-ID
// provider has not been registered. Connector names are case-insensitive.
func RegisterConnector(name string, factory ConnectorFactory) {
	connectorFactories.Store(strings.ToLower(strings.TrimSpace(name)), factory)
}

// UnregisterConnector removes a server-side connector factory and its
// Explain display-name registration.
func UnregisterConnector(name string) {
	normalized := strings.ToLower(strings.TrimSpace(name))
	connectorFactories.Delete(normalized)
	connectorExplainNames.Delete(normalized)
}

// RegisterConnectorDisplayName installs the stable source-family name used by
// Explain for one connector. The connector implementation name (for example,
// iceberg-rest) is deliberately kept separate from this user-facing name.
func RegisterConnectorDisplayName(name, displayName string) {
	normalized := strings.ToLower(strings.TrimSpace(name))
	displayName = strings.TrimSpace(displayName)
	if normalized == "" || displayName == "" {
		return
	}
	connectorExplainNames.Store(normalized, displayName)
}

// UnregisterConnectorDisplayName removes one connector's Explain display name.
func UnregisterConnectorDisplayName(name string) {
	connectorExplainNames.Delete(strings.ToLower(strings.TrimSpace(name)))
}

// ExplainSourceName resolves a connector implementation name to its stable
// user-facing source family. Unknown connectors intentionally use a generic
// label rather than exposing an implementation-specific identifier.
func ExplainSourceName(connector string) string {
	if value, ok := connectorExplainNames.Load(strings.ToLower(strings.TrimSpace(connector))); ok {
		if displayName, valid := value.(string); valid && displayName != "" {
			return displayName
		}
	}
	return "External"
}

// ExplainExternalTableFullScanName returns the Explain-only display name for
// an external table full scan. Internal plan types remain TableFullScan.
func ExplainExternalTableFullScanName(connector string) string {
	return ExplainSourceName(connector) + "TableFullScan"
}

// RegisterIdentityProvider installs a provider before SQL registration, so
// CREATE EXTERNAL TABLE can load an authoritative Catalog schema.
func RegisterIdentityProvider(identity ExternalIdentity, provider TableProvider) {
	identityProviders.Store(identityKey(identity), provider)
}

// ResolveSchema loads a Catalog schema through the registered provider.
func ResolveSchema(ctx context.Context, identity ExternalIdentity) ([]*model.ColumnInfo, error) {
	value, ok := identityProviders.Load(identityKey(identity))
	if ok {
		provider, ok := value.(SchemaProvider)
		if !ok {
			return nil, errors.New("external table provider does not expose a schema")
		}
		return provider.Schema(ctx, identity)
	}
	factoryValue, ok := connectorFactories.Load(strings.ToLower(identity.Connector))
	if !ok {
		return nil, fmt.Errorf("%w: external identity %s", ErrProviderNotRegistered, identityKey(identity))
	}
	factory, ok := factoryValue.(ConnectorFactory)
	if !ok {
		return nil, fmt.Errorf("%w: connector factory %s has invalid type", ErrProviderNotRegistered, identity.Connector)
	}
	provider, err := factory(ctx, &model.TableInfo{
		ExternalConnector: identity.Connector, ExternalCatalogProfile: identity.CatalogProfile,
		ExternalNamespace: identity.Namespace, ExternalTableName: identity.Table,
		ExternalCredentialProfile: identity.CredentialProfile,
	})
	if err != nil {
		return nil, err
	}
	schemaProvider, ok := provider.(SchemaProvider)
	if !ok {
		return nil, errors.New("external connector provider does not expose a schema")
	}
	return schemaProvider.Schema(ctx, identity)
}

func identityKey(identity ExternalIdentity) string {
	return identity.Connector + "\x00" + identity.CatalogProfile + "\x00" + identity.Namespace + "\x00" + identity.Table + "\x00" + identity.CredentialProfile
}

// NewReader resolves the registered provider and creates a reader for a
// statement. Provider lookup and capability checks happen at statement start.
func NewReader(ctx context.Context, tableInfo *model.TableInfo) (BatchReader, error) {
	if err := validateReaderRequest(tableInfo); err != nil {
		return nil, err
	}
	provider, err := resolveProvider(ctx, tableInfo)
	if err != nil {
		return nil, err
	}
	return provider.NewReader(ctx, tableInfo)
}

// NewReaderWithObjectContext resolves a provider and requires its pinned
// execution seam. It intentionally never falls back to NewReader, because
// doing so would allow a worker to reload a newer remote snapshot.
func NewReaderWithObjectContext(ctx context.Context, tableInfo *model.TableInfo, objectContext ExternalObjectContext) (BatchReader, error) {
	if err := validateReaderRequest(tableInfo); err != nil {
		return nil, err
	}
	if err := objectContext.Validate(); err != nil {
		return nil, err
	}
	if err := authorizeExternalObjectContext(ctx, objectContext); err != nil {
		return nil, err
	}
	provider, err := resolveProvider(ctx, tableInfo)
	if err != nil {
		return nil, err
	}
	pinnedProvider, ok := provider.(PinnedTableProvider)
	if !ok {
		return nil, fmt.Errorf("%w: connector %s", ErrPinnedProviderNotSupported, tableInfo.ExternalConnector)
	}
	return pinnedProvider.NewReaderWithContext(ctx, objectContext)
}

// PinnedSnapshotContextForObject adapts one immutable object context to the
// connector-neutral statement context used by pushdown negotiation. The
// external object identity and Snapshot are checked separately by the adapter;
// the numeric ID is only a local contract token for this in-process seam.
func PinnedSnapshotContextForObject(objectContext ExternalObjectContext) externalscan.PinnedSnapshotContext {
	return externalscan.PinnedSnapshotContext{
		SourceIdentity:    externalscan.SourceIdentity{CatalogUUID: objectContext.Identity.CatalogUUID, Namespace: append([]string(nil), objectContext.Identity.Namespace...), Table: objectContext.Identity.Table},
		VirtualObjectID:   1,
		SchemaFingerprint: objectContext.SchemaFingerprint,
		SnapshotID:        strconv.FormatInt(objectContext.SnapshotID, 10),
		ManifestList:      objectContext.ManifestList,
	}
}

// NewReaderWithPushdown negotiates source operations once and passes the
// immutable object context to a connector without reloading Catalog metadata.
func NewReaderWithPushdown(ctx context.Context, tableInfo *model.TableInfo, objectContext ExternalObjectContext, request PushdownRequest) (BatchReader, NegotiatedPushdown, error) {
	request.Context = ctx
	if err := validateReaderRequest(tableInfo); err != nil {
		return nil, NegotiatedPushdown{}, err
	}
	if err := objectContext.Validate(); err != nil {
		return nil, NegotiatedPushdown{}, err
	}
	if err := authorizeExternalObjectContext(ctx, objectContext); err != nil {
		return nil, NegotiatedPushdown{}, err
	}
	if request.SnapshotContext == nil {
		return nil, NegotiatedPushdown{}, fmt.Errorf("%w: missing pinned snapshot context", ErrExternalObjectContextInvalid)
	}
	if err := request.SnapshotContext.Validate(); err != nil {
		return nil, NegotiatedPushdown{}, err
	}
	if request.SnapshotContext.SourceIdentity.CatalogUUID != objectContext.Identity.CatalogUUID || request.SnapshotContext.SourceIdentity.Table != objectContext.Identity.Table || request.SnapshotContext.SnapshotID != strconv.FormatInt(objectContext.SnapshotID, 10) {
		return nil, NegotiatedPushdown{}, fmt.Errorf("%w: pushdown request does not match pinned object context", ErrExternalObjectContextMismatch)
	}
	provider, err := resolveProvider(ctx, tableInfo)
	if err != nil {
		return nil, NegotiatedPushdown{}, err
	}
	capabilities := CapabilitySet{}
	if capabilityProvider, ok := provider.(CapabilityProvider); ok {
		capabilities, err = capabilityProvider.Capabilities(ctx, objectContext)
		if err != nil {
			return nil, NegotiatedPushdown{}, err
		}
	}
	negotiated := Negotiate(capabilities, request)
	if negotiated.RowCountAccepted {
		if rowCounter, ok := provider.(RowCountProvider); ok {
			count, exact, err := rowCounter.RowCount(ctx, objectContext)
			if err != nil {
				return nil, negotiated, err
			}
			if exact && count >= 0 {
				return &metadataRowCountReader{count: count}, negotiated, nil
			}
		}
		// Capability is an opt-in claim, but a particular snapshot may still
		// lack sufficient metadata.  Preserve correctness by falling back to a
		// normal scan instead of returning a fabricated count.
		negotiated.RowCountAccepted = false
		negotiated.FallbackReasons = appendUniqueFallback(negotiated.FallbackReasons, FallbackRowCountUnavailable)
		if negotiated.FallbackReason == "" {
			negotiated.FallbackReason = FallbackRowCountUnavailable
		}
	}
	if parallelProvider, ok := provider.(ParallelPushdownScanPlanProvider); ok {
		snapshot, splits, factory, err := parallelProvider.PlanParallelScanWithPushdown(ctx, objectContext, negotiated)
		if err != nil {
			return nil, negotiated, err
		}
		budget, ok := externalscan.BudgetFromContext(ctx)
		if !ok {
			budget = externalscan.DefaultRuntime().NewQueryBudget()
		}
		workers := 2
		// A tiny source LIMIT does not benefit from opening every split. One
		// bounded worker avoids fan-out/cancellation overhead; LimitExec still
		// enforces the exact global result count.
		if negotiated.LimitAccepted && negotiated.AcceptedLimit <= 1024 {
			workers = 1
		}
		reader := newParallelBatchReader(snapshot, splits, factory, workers, budget)
		reader.diagnostic.SetPushdownDiagnostic(pushdownDiagnosticFromNegotiated(request, negotiated))
		return reader, negotiated, nil
	}
	pushdownProvider, ok := provider.(PushdownTableProvider)
	if !ok {
		return nil, NegotiatedPushdown{}, fmt.Errorf("%w: connector %s", ErrPushdownProviderNotSupported, tableInfo.ExternalConnector)
	}
	reader, err := pushdownProvider.NewReaderWithPushdown(ctx, objectContext, negotiated)
	if err != nil {
		return nil, negotiated, err
	}
	return reader, negotiated, nil
}

type metadataRowCountReader struct {
	count  int64
	opened bool
}

func (r *metadataRowCountReader) Open(context.Context) error {
	r.opened = true
	return nil
}

func (r *metadataRowCountReader) Next(context.Context) (ExternalBatch, error) {
	if !r.opened {
		return ExternalBatch{}, errors.New("metadata row-count reader is not open")
	}
	return ExternalBatch{}, io.EOF
}

func (r *metadataRowCountReader) Close() error {
	r.opened = false
	return nil
}

func (r *metadataRowCountReader) MetadataRowCount() (int64, bool) { return r.count, true }

func appendUniqueFallback(reasons []FallbackReason, reason FallbackReason) []FallbackReason {
	for _, existing := range reasons {
		if existing == reason {
			return reasons
		}
	}
	return append(reasons, reason)
}

func pushdownDiagnosticFromNegotiated(request PushdownRequest, negotiated NegotiatedPushdown) externalscan.PushdownDiagnostic {
	requested := make([]string, 0, 3)
	accepted := make([]string, 0, 3)
	if len(request.Projection) > 0 {
		requested = append(requested, "projection")
	}
	if request.Filter != "" {
		requested = append(requested, "filter")
	}
	if request.Limit > 0 {
		requested = append(requested, "limit")
	}
	if request.RowCount {
		requested = append(requested, "row_count")
	}
	if request.JoinKeySet != nil {
		requested = append(requested, "join_key_collection")
	}
	if len(negotiated.AcceptedProjection) > 0 {
		accepted = append(accepted, "projection")
	}
	if negotiated.AcceptedFilter != "" {
		accepted = append(accepted, "filter")
	}
	if negotiated.LimitAccepted {
		accepted = append(accepted, "limit")
	}
	if negotiated.RowCountAccepted {
		accepted = append(accepted, "row_count")
	}
	if negotiated.JoinKeySetAccepted {
		accepted = append(accepted, "join_key_collection")
	}
	fallbacks := make(map[string]int64, len(negotiated.FallbackReasons))
	for _, reason := range negotiated.FallbackReasons {
		fallbacks[string(reason)]++
	}
	return externalscan.PushdownDiagnostic{RequestedOperations: requested, AcceptedOperations: accepted, ResidualFilter: negotiated.ResidualFilter, Fallbacks: fallbacks}
}

// NewParallelReaderWithObjectContext uses the optional bounded split seam. It
// fails closed when a provider has not opted into split planning, preserving the
// existing pinned-reader path for connectors that are not yet parallel-aware.
func NewParallelReaderWithObjectContext(ctx context.Context, tableInfo *model.TableInfo, objectContext ExternalObjectContext, maxWorkers int, budget *externalscan.BudgetPair) (BatchReader, error) {
	if err := validateReaderRequest(tableInfo); err != nil {
		return nil, err
	}
	if err := objectContext.Validate(); err != nil {
		return nil, err
	}
	if err := authorizeExternalObjectContext(ctx, objectContext); err != nil {
		return nil, err
	}
	provider, err := resolveProvider(ctx, tableInfo)
	if err != nil {
		return nil, err
	}
	parallelProvider, ok := provider.(ParallelScanPlanProvider)
	if !ok {
		return nil, fmt.Errorf("%w: connector %s", ErrPinnedProviderNotSupported, tableInfo.ExternalConnector)
	}
	snapshot, splits, factory, err := parallelProvider.PlanParallelScan(ctx, objectContext)
	if err != nil {
		return nil, err
	}
	if budget == nil {
		budget = externalscan.DefaultRuntime().NewQueryBudget()
	}
	return newParallelBatchReader(snapshot, splits, factory, maxWorkers, budget), nil
}

type parallelBatchReader struct {
	snapshot   externalscan.PinnedSnapshotContext
	splits     []externalscan.ScanSplit
	factory    externalscan.SplitReaderFactory
	maxWorkers int
	budget     *externalscan.BudgetPair
	results    chan ExternalBatch
	done       chan struct{}
	cancel     context.CancelFunc
	err        error
	opened     bool
	delivered  bool
	diagnostic *externalscan.DiagnosticRecorder
}

func newParallelBatchReader(snapshot externalscan.PinnedSnapshotContext, splits []externalscan.ScanSplit, factory externalscan.SplitReaderFactory, maxWorkers int, budget *externalscan.BudgetPair) *parallelBatchReader {
	diagnostic := externalscan.NewDiagnosticRecorder(snapshot.SourceIdentity, snapshot.SnapshotID)
	return &parallelBatchReader{snapshot: snapshot, splits: splits, factory: factory, maxWorkers: maxWorkers, budget: budget, diagnostic: diagnostic}
}

func (r *parallelBatchReader) Open(ctx context.Context) error {
	if r.opened {
		return errors.New("parallel external reader is already open")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r.maxWorkers <= 0 {
		return errors.New("parallel external reader max workers must be positive")
	}
	r.results = make(chan ExternalBatch, 1)
	r.done = make(chan struct{})
	r.delivered = false
	// The controller lifetime is owned by the reader. Query cancellation is
	// observed by Next (and cancels the controller there) so a context that is
	// released immediately after the final batch cannot race the controller's
	// terminal success transition.
	runCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	if err := ctx.Err(); err != nil {
		r.cancel()
	}
	consumer := parallelBatchConsumer{results: r.results}
	controller, err := externalscan.NewParallelController(externalscan.ControllerConfig{
		Snapshot: r.snapshot, Splits: r.splits, Budget: r.budget, Factory: r.factory, Consumer: consumer, Diagnostic: r.diagnostic,
	}, r.maxWorkers)
	if err != nil {
		r.cancel()
		return err
	}
	r.opened = true
	go func() {
		r.err = controller.Run(runCtx)
		close(r.results)
		close(r.done)
	}()
	return nil
}

type parallelBatchConsumer struct{ results chan<- ExternalBatch }

func (c parallelBatchConsumer) Consume(ctx context.Context, batch externalscan.ExternalBatch) error {
	rows, rowsOK := batch.Rows.([][]types.Datum)
	columnar, columnarOK := batch.Rows.(*ColumnarBatch)
	if !rowsOK && !columnarOK {
		return fmt.Errorf("parallel external batch has unsupported rows type %T", batch.Rows)
	}
	select {
	case c.results <- ExternalBatch{SplitID: batch.SplitID, SnapshotID: batch.SnapshotID, Rows: rows, Columnar: columnar, Bytes: batch.Bytes}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *parallelBatchReader) Next(ctx context.Context) (ExternalBatch, error) {
	if !r.opened {
		return ExternalBatch{}, errors.New("parallel external reader is not open")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		select {
		case <-r.done:
			if r.err != nil {
				return ExternalBatch{}, r.err
			}
			return ExternalBatch{}, io.EOF
		default:
			r.cancel()
			return ExternalBatch{}, err
		}
	}
	select {
	case batch, ok := <-r.results:
		if ok {
			r.delivered = true
			return batch, nil
		}
		if r.err != nil {
			return ExternalBatch{}, r.err
		}
		return ExternalBatch{}, io.EOF
	case <-ctx.Done():
		// A query context may be released at the same time the controller
		// publishes its terminal EOF. Prefer the terminal result when the
		// controller is already done; otherwise propagate cancellation.
		select {
		case <-r.done:
			if r.err != nil {
				return ExternalBatch{}, r.err
			}
			return ExternalBatch{}, io.EOF
		default:
		}
		if r.delivered {
			timer := time.NewTimer(100 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-r.done:
				if r.err != nil {
					return ExternalBatch{}, r.err
				}
				return ExternalBatch{}, io.EOF
			case <-timer.C:
			}
		}
		r.cancel()
		return ExternalBatch{}, ctx.Err()
	}
}

func (r *parallelBatchReader) Close() error {
	if !r.opened {
		return nil
	}
	r.cancel()
	<-r.done
	r.opened = false
	// Close is also used by upper SQL operators when they intentionally stop
	// early (for example, LIMIT has produced enough rows). The controller's
	// context.Canceled in that path is expected cleanup, not a statement error;
	// real source/controller failures remain fail-closed and are returned.
	if errors.Is(r.err, context.Canceled) || errors.Is(r.err, externalscan.ErrCancelled) {
		return nil
	}
	return r.err
}

func (r *parallelBatchReader) ScanDiagnostic() externalscan.ScanDiagnostic {
	return r.diagnostic.Snapshot()
}

// ScanMetrics adapts controller diagnostics to the executor's common metrics
// surface. Parallel readers do not have a connector-specific file metrics
// provider, but their redacted diagnostic counters are authoritative for the
// selected/read split counts and row/byte totals.
func (r *parallelBatchReader) ScanMetrics() ScanMetrics {
	diagnostic := r.diagnostic.Snapshot()
	snapshotID, _ := strconv.ParseInt(diagnostic.SnapshotID, 10, 64)
	return ScanMetrics{
		SnapshotID:                 snapshotID,
		SelectedFiles:              diagnostic.SelectedFiles,
		PrunedFiles:                diagnostic.PrunedFiles,
		ReadFiles:                  diagnostic.ReadFiles,
		SelectedRowGroups:          diagnostic.SelectedRowGroups,
		PrunedRowGroups:            diagnostic.PrunedRowGroups,
		RetainedUncertainRowGroups: diagnostic.RetainedUncertainRowGroups,
		Rows:                       diagnostic.Rows,
		Bytes:                      diagnostic.Bytes,
	}
}

var _ BatchReader = (*parallelBatchReader)(nil)

func validateReaderRequest(tableInfo *model.TableInfo) error {
	if !LakeCapabilityEnabled() {
		return ErrCapabilityDisabled
	}
	if tableInfo == nil {
		return errors.New("external table metadata is nil")
	}
	return nil
}

func resolveProvider(ctx context.Context, tableInfo *model.TableInfo) (TableProvider, error) {
	value, ok := providers.Load(tableInfo.ID)
	if ok {
		provider, valid := value.(TableProvider)
		if !valid || provider == nil {
			return nil, fmt.Errorf("%w: table ID %d has invalid provider", ErrProviderNotRegistered, tableInfo.ID)
		}
		return provider, nil
	}
	factoryValue, ok := connectorFactories.Load(strings.ToLower(tableInfo.ExternalConnector))
	if !ok {
		return nil, fmt.Errorf("%w: table ID %d", ErrProviderNotRegistered, tableInfo.ID)
	}
	factory, ok := factoryValue.(ConnectorFactory)
	if !ok {
		return nil, fmt.Errorf("%w: connector factory %s has invalid type", ErrProviderNotRegistered, tableInfo.ExternalConnector)
	}
	provider, err := factory(ctx, tableInfo)
	if err != nil {
		return nil, err
	}
	if provider == nil {
		return nil, fmt.Errorf("%w: connector factory %s returned nil provider", ErrProviderNotRegistered, tableInfo.ExternalConnector)
	}
	return provider, nil
}

// ValidateReader checks the lightweight statement-start prerequisites without
// creating a provider or opening any external files. The executor uses this to
// preserve early capability/provider errors while deferring source I/O.
func ValidateReader(tableInfo *model.TableInfo) error {
	if !LakeCapabilityEnabled() {
		return ErrCapabilityDisabled
	}
	if tableInfo == nil {
		return errors.New("external table metadata is nil")
	}
	if _, ok := providers.Load(tableInfo.ID); ok {
		return nil
	}
	if _, ok := connectorFactories.Load(strings.ToLower(tableInfo.ExternalConnector)); !ok {
		return fmt.Errorf("%w: table ID %d", ErrProviderNotRegistered, tableInfo.ID)
	}
	return nil
}

// MockProvider is a deterministic provider for SQL integration tests.
type MockProvider struct {
	Batches       []ExternalBatch
	SchemaColumns []*model.ColumnInfo
	PushedDown    string
	Residual      string
}

// NewReader implements TableProvider.
func (p MockProvider) NewReader(context.Context, *model.TableInfo) (BatchReader, error) {
	// Copy the batch slice so appending to the fixture after statement start
	// cannot change which batches an in-flight query observes. Columnar batches
	// are owned and released by the reader, so clone their buffers as well;
	// otherwise a second statement against the deterministic mock would see a
	// batch released by the first statement.
	batches := append([]ExternalBatch(nil), p.Batches...)
	for i := range batches {
		if batches[i].Columnar == nil {
			continue
		}
		original := batches[i].Columnar
		clone := &ColumnarBatch{RowCount: original.RowCount, Bytes: original.Bytes}
		clone.Projection = append([]int(nil), original.Projection...)
		clone.Columns = make([][]types.Datum, len(original.Columns))
		for column, values := range original.Columns {
			clone.Columns[column] = append([]types.Datum(nil), values...)
		}
		batches[i].Columnar = clone
	}
	return &mockBatchReader{batches: batches, metrics: ScanMetrics{PushedDown: p.PushedDown, Residual: p.Residual}}, nil
}

// Schema implements SchemaProvider for registration tests.
func (p MockProvider) Schema(context.Context, ExternalIdentity) ([]*model.ColumnInfo, error) {
	return p.SchemaColumns, nil
}

func (p MockProvider) ScanPlan() ScanMetrics {
	return ScanMetrics{PushedDown: p.PushedDown, Residual: p.Residual}
}

type mockBatchReader struct {
	batches []ExternalBatch
	idx     int
	opened  bool
	metrics ScanMetrics
}

func (r *mockBatchReader) ScanMetrics() ScanMetrics { return r.metrics }

func (r *mockBatchReader) Open(context.Context) error {
	r.idx = 0
	r.opened = true
	return nil
}

func (r *mockBatchReader) Next(ctx context.Context) (ExternalBatch, error) {
	if err := ctx.Err(); err != nil {
		return ExternalBatch{}, err
	}
	if !r.opened {
		return ExternalBatch{}, errors.New("external batch reader is not open")
	}
	if r.idx >= len(r.batches) {
		return ExternalBatch{}, io.EOF
	}
	b := r.batches[r.idx]
	r.idx++
	return b, nil
}

func (r *mockBatchReader) Close() error {
	r.opened = false
	return nil
}
