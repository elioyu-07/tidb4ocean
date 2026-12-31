// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

type parquetSplitReader struct {
	reader external.BatchReader
	split  externalscan.ScanSplit
}

// MetadataManifestLoader is an optional extension of ManifestLoader.  It lets
// production loaders resolve Iceberg field-ID keyed manifest maps using the
// same pinned schema that planned the statement, while preserving the small
// metadata-agnostic loader seam used by deterministic tests.
type MetadataManifestLoader interface {
	PlanWithMetadata(context.Context, int64, string, TableMetadata) ([]ScanTask, error)
}

func (r parquetSplitReader) Open(ctx context.Context, split externalscan.ScanSplit) error {
	if split.SplitID != r.split.SplitID || split.SnapshotID != r.split.SnapshotID {
		return externalscan.ErrSnapshotMismatch
	}
	if split.SchemaFingerprint != r.split.SchemaFingerprint {
		return externalscan.ErrSchemaMismatch
	}
	return r.reader.Open(ctx)
}

func (r parquetSplitReader) Next(ctx context.Context) (externalscan.ExternalBatch, error) {
	batch, err := r.reader.Next(ctx)
	if err != nil {
		return externalscan.ExternalBatch{}, err
	}
	// The scan controller validated this split. The file reader can supply a
	// snapshot without the catalog schema. Bind the pair at handoff, never
	// overwrite conflicting identity or change decoder filtering decisions.
	if batch.SnapshotID != "" && batch.SnapshotID != r.split.SnapshotID {
		batch.Release()
		return externalscan.ExternalBatch{}, externalscan.ErrSnapshotMismatch
	}
	rows := any(batch.Rows)
	if b := batch.Columnar; b != nil {
		if r.split.SnapshotID == "" || (b.SnapshotID != "" && b.SnapshotID != r.split.SnapshotID) {
			batch.Release()
			return externalscan.ExternalBatch{}, externalscan.ErrSnapshotMismatch
		}
		if r.split.SchemaFingerprint == "" || (b.SchemaFingerprint != "" && b.SchemaFingerprint != r.split.SchemaFingerprint) {
			batch.Release()
			return externalscan.ExternalBatch{}, externalscan.ErrSchemaMismatch
		}
		b.SnapshotID, b.SchemaFingerprint = r.split.SnapshotID, r.split.SchemaFingerprint
		rows = b
	}
	return externalscan.ExternalBatch{SplitID: r.split.SplitID, SnapshotID: r.split.SnapshotID, Rows: rows, Bytes: batch.Bytes}, nil
}

func (r parquetSplitReader) Close() error { return r.reader.Close() }

// ScanDiagnostic forwards split-local metadata pruning counters to the
// bounded scan controller.  The underlying reader is optional; connectors
// without diagnostics simply contribute zero counters.
func (r parquetSplitReader) ScanDiagnostic() externalscan.ScanDiagnostic {
	if provider, ok := r.reader.(external.ScanDiagnosticProvider); ok {
		return provider.ScanDiagnostic()
	}
	if provider, ok := r.reader.(external.ScanMetricsProvider); ok {
		metrics := provider.ScanMetrics()
		return externalscan.ScanDiagnostic{
			SelectedRowGroups:          metrics.SelectedRowGroups,
			PrunedRowGroups:            metrics.PrunedRowGroups,
			RetainedUncertainRowGroups: metrics.RetainedUncertainRowGroups,
			SelectedPages:              metrics.SelectedPages,
			PrunedPages:                metrics.PrunedPages,
			RetainedUncertainPages:     metrics.RetainedUncertainPages,
			RemoteRequests:             metrics.RemoteRequests,
			RemoteBytes:                metrics.RemoteBytes,
			Prefetches:                 metrics.Prefetches,
			CacheHits:                  metrics.CacheHits,
			CacheMisses:                metrics.CacheMisses,
			CacheEvictions:             metrics.CacheEvictions,
			MetadataWorkers:            metrics.MetadataWorkers,
			MetadataThreshold:          metrics.MetadataThreshold,
		}
	}
	return externalscan.ScanDiagnostic{}
}

func namespaceMatches(configured string, namespace []string) bool {
	if len(namespace) == 1 {
		return configured == namespace[0]
	}
	return configured == strings.Join(namespace, ".")
}

func (p *Provider) newReader(ctx context.Context, metadata TableMetadata) (external.BatchReader, error) {
	return p.newReaderWithFieldIDs(ctx, metadata, nil, nil)
}

func (p *Provider) newReaderWithFieldIDs(ctx context.Context, metadata TableMetadata, fieldIDs []int, fieldRequired []bool) (external.BatchReader, error) {
	tasks, prunedFiles, pushedDown, err := p.planTasks(ctx, metadata)
	if err != nil {
		return nil, err
	}
	identity := externalscan.SourceIdentity{CatalogUUID: p.CatalogUUID, Namespace: strings.Split(p.Namespace, "."), Table: p.Table}
	if identity.CatalogUUID == "" {
		identity.CatalogUUID = "iceberg"
	}
	if len(identity.Namespace) == 0 || identity.Namespace[0] == "" {
		identity.Namespace = []string{"default"}
	}
	schemaHash, _ := schemaFingerprint(metadata)
	result := &reader{
		tasks: tasks, snapshotID: metadata.CurrentSnapshot, prunedFiles: prunedFiles,
		pushedDown: pushedDown, residual: "sql-filter", sourceIdentity: identity, schemaFingerprint: schemaHash,
		dynamicFilter: p.DynamicFilterDomain,
	}
	if p.Store != nil && p.Decoder != nil {
		files := make([]string, 0, selectedFileCount(tasks))
		for _, task := range tasks {
			files = append(files, task.DataFiles...)
		}
		options := externalparquet.PushdownOptions{SnapshotID: strconv.FormatInt(metadata.CurrentSnapshot, 10), DynamicFilter: p.DynamicFilterDomain, FieldIDs: append([]int(nil), fieldIDs...), FieldRequired: append([]bool(nil), fieldRequired...)}
		result.delegate = externalparquet.NewReaderWithPushdown(p.Store, files, options, p.Decoder, p.Retries)
	}
	return result, nil
}

func (p *Provider) planTasks(ctx context.Context, metadata TableMetadata) ([]ScanTask, int64, string, error) {
	manifestPath := metadata.ManifestLists[metadata.CurrentSnapshot]
	if manifestPath == "" {
		return nil, 0, "", fmt.Errorf("%w: manifest list missing for snapshot %d", ErrInvalidMetadata, metadata.CurrentSnapshot)
	}
	if p.DynamicFilterDomain != nil {
		domain := p.DynamicFilterDomain
		if err := domain.Validate(); err != nil {
			return nil, 0, "", fmt.Errorf("%w: dynamic filter: %v", externalscan.ErrIdentityMismatch, err)
		}
		if domain.SnapshotContext == nil || domain.SnapshotContext.SnapshotID != strconv.FormatInt(metadata.CurrentSnapshot, 10) || domain.SnapshotContext.ManifestList != manifestPath {
			return nil, 0, "", fmt.Errorf("%w: dynamic filter snapshot does not match planned snapshot", externalscan.ErrIdentityMismatch)
		}
	}
	started := time.Now()
	var err error
	var tasks []ScanTask
	if p.Manifests != nil {
		started = time.Now()
		if metadataLoader, ok := p.Manifests.(MetadataManifestLoader); ok && len(metadata.Schemas) > 0 {
			tasks, err = metadataLoader.PlanWithMetadata(ctx, metadata.CurrentSnapshot, manifestPath, metadata)
		} else {
			tasks, err = p.Manifests.Plan(ctx, metadata.CurrentSnapshot, manifestPath)
		}
		external.RecordScanPhase(ctx, external.ScanPhaseManifest, time.Since(started))
		if err != nil {
			return nil, 0, "", err
		}
	}
	allTasks := tasks
	for _, task := range tasks {
		if task.SnapshotID != "" && task.SnapshotID != strconv.FormatInt(metadata.CurrentSnapshot, 10) {
			return nil, 0, "", fmt.Errorf("%w: task snapshot %s does not match %d", externalscan.ErrSnapshotMismatch, task.SnapshotID, metadata.CurrentSnapshot)
		}
		if err := task.Metrics.Validate(); err != nil {
			return nil, 0, "", err
		}
		if task.DeleteFilesPresent {
			return nil, 0, "", fmt.Errorf("%w: snapshot %d", ErrDeleteSemanticsUnsupported, metadata.CurrentSnapshot)
		}
	}
	started = time.Now()
	tasks = PruneTasks(tasks, p.Prune)
	if p.DynamicFilterDomain != nil {
		tasks = pruneTasksByDynamicFilter(tasks, *p.DynamicFilterDomain)
	}
	if len(p.PartitionPredicates) > 0 {
		identity := externalscan.SourceIdentity{CatalogUUID: p.CatalogUUID, Namespace: strings.Split(p.Namespace, "."), Table: p.Table}
		if identity.CatalogUUID == "" {
			identity.CatalogUUID = "iceberg"
		}
		if len(identity.Namespace) == 0 || identity.Namespace[0] == "" {
			identity.Namespace = []string{"default"}
		}
		schemaHash := p.PinnedSchemaFingerprint
		if schemaHash == "" {
			var hashErr error
			schemaHash, hashErr = schemaFingerprint(metadata)
			if hashErr != nil {
				return nil, 0, "", hashErr
			}
		}
		if len(metadata.PartitionSpecs) == 0 {
			// Legacy deterministic fixtures may not carry a partition spec. Keep
			// the pre-existing field-name pruning behavior for those fixtures;
			// production metadata with specs uses the field-ID path below.
			optimized, _, pruneErr := EvaluateTaskPruning(tasks, p.PartitionPredicates, identity, strconv.FormatInt(metadata.CurrentSnapshot, 10), schemaHash)
			if pruneErr != nil {
				return nil, 0, "", pruneErr
			}
			tasks = optimized
		} else {
			bindings, bindingErr := ValidateMetadataSchema(metadata)
			if bindingErr != nil {
				return nil, 0, "", bindingErr
			}
			optimized := make([]ScanTask, 0, len(tasks))
			for _, task := range tasks {
				spec, specErr := partitionSpecForTask(metadata, task)
				if specErr != nil {
					optimized = append(optimized, task)
					continue
				}
				projected := make([]PartitionPredicate, 0, len(p.PartitionPredicates))
				allSafe := true
				for _, predicate := range p.PartitionPredicates {
					projectedPredicate, safe, _ := projectPartitionPredicate(spec, bindings, predicate)
					if !safe {
						allSafe = false
						break
					}
					projected = append(projected, projectedPredicate)
				}
				if !allSafe || len(projected) == 0 {
					optimized = append(optimized, task)
					continue
				}
				selected, _, pruneErr := EvaluateTaskPruning([]ScanTask{task}, projected, identity, strconv.FormatInt(metadata.CurrentSnapshot, 10), schemaHash)
				if pruneErr != nil {
					return nil, 0, "", pruneErr
				}
				optimized = append(optimized, selected...)
			}
			tasks = optimized
		}
	}
	external.RecordScanPhase(ctx, external.ScanPhasePrune, time.Since(started))
	prunedFiles := int64(0)
	for _, task := range allTasks {
		prunedFiles += int64(len(task.DataFiles))
	}
	for _, task := range tasks {
		prunedFiles -= int64(len(task.DataFiles))
	}
	pushedDown := ""
	if p.Prune != nil {
		pushedDown = "partition-pruning"
	}
	return tasks, prunedFiles, pushedDown, nil
}

func pruneTasksByDynamicFilter(tasks []ScanTask, domain external.DynamicFilterDomain) []ScanTask {
	if domain.Column == "" {
		return tasks
	}
	// Unknown/summary domains carry no negative proof in the source-neutral
	// contract. Empty is the only representation that can prove an inner join
	// has no candidates without opening files.
	if domain.Representation == external.DynamicFilterEmpty {
		return nil
	}
	if domain.Representation != external.DynamicFilterRange && domain.Representation != external.DynamicFilterExact {
		return tasks
	}
	if domain.Representation == external.DynamicFilterRange && len(domain.Ranges) == 0 {
		return tasks
	}
	if domain.Representation == external.DynamicFilterExact && len(domain.Values) == 0 {
		return nil
	}
	result := make([]ScanTask, 0, len(tasks))
	for _, task := range tasks {
		lower, lowerOK := metricInt64(task.LowerBounds[domain.Column])
		upper, upperOK := metricInt64(task.UpperBounds[domain.Column])
		if !lowerOK || !upperOK {
			// Missing bounds are uncertainty, never exclusion proof.
			result = append(result, task)
			continue
		}
		if lower > upper {
			// Contradictory statistics are corruption/uncertainty, never
			// exclusion proof. Keep the complete candidate for residual Join
			// evaluation and let diagnostics classify the metadata fallback.
			result = append(result, task)
			continue
		}
		matches := false
		if domain.Representation == external.DynamicFilterExact {
			for _, value := range domain.Values {
				if value >= lower && value <= upper {
					matches = true
					break
				}
			}
		} else {
			for _, candidate := range domain.Ranges {
				if candidate.Min > candidate.Max {
					continue
				}
				if upper >= candidate.Min && lower <= candidate.Max {
					matches = true
					break
				}
			}
		}
		if matches {
			result = append(result, task)
		}
	}
	return result
}

func metricInt64(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int8:
		return int64(typed), true
	case int16:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case uint:
		if uint64(typed) > math.MaxInt64 {
			return 0, false
		}
		return int64(typed), true
	case uint8:
		return int64(typed), true
	case uint16:
		return int64(typed), true
	case uint32:
		return int64(typed), true
	case uint64:
		if typed > math.MaxInt64 {
			return 0, false
		}
		return int64(typed), true
	default:
		return 0, false
	}
}

func selectedFileCount(tasks []ScanTask) int {
	count := 0
	for _, task := range tasks {
		count += len(task.DataFiles)
	}
	return count
}

// ScanTask is deterministic work derived from one fixed snapshot.
type ScanTask struct {
	SnapshotID         string                 `json:"snapshot_id"`
	Manifest           string                 `json:"manifest"`
	PartitionSpecID    int                    `json:"partition_spec_id,omitempty"`
	SchemaID           int                    `json:"schema_id,omitempty"`
	Content            int                    `json:"content,omitempty"`
	DataFiles          []string               `json:"data_files"`
	RecordCount        int64                  `json:"record_count,omitempty"`
	RecordCountKnown   bool                   `json:"record_count_known,omitempty"`
	DeleteFilesPresent bool                   `json:"delete_files_present,omitempty"`
	PartitionValues    map[string]any         `json:"partition_values,omitempty"`
	LowerBounds        map[string]any         `json:"lower_bounds,omitempty"`
	UpperBounds        map[string]any         `json:"upper_bounds,omitempty"`
	Metrics            IcebergDataFileMetrics `json:"metrics,omitempty"`
}

// ManifestLoader plans manifest-backed scan tasks. A production implementation
// can decode Avro manifests; tests use deterministic JSON fixtures.
type ManifestLoader interface {
	Plan(context.Context, int64, string) ([]ScanTask, error)
}

type JSONManifestLoader struct {
	Load func(context.Context, string) ([]string, error)
}

func (l JSONManifestLoader) Plan(ctx context.Context, snapshotID int64, manifestList string) ([]ScanTask, error) {
	if l.Load == nil {
		return nil, nil
	}
	manifests, err := l.Load(ctx, manifestList)
	if err != nil {
		return nil, err
	}
	tasks := make([]ScanTask, 0, len(manifests))
	for _, manifest := range manifests {
		files, err := l.Load(ctx, manifest)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, ScanTask{SnapshotID: strconv.FormatInt(snapshotID, 10), Manifest: manifest, DataFiles: files})
	}
	return tasks, nil
}

type reader struct {
	tasks             []ScanTask
	snapshotID        int64
	prunedFiles       int64
	pushedDown        string
	residual          string
	sourceIdentity    externalscan.SourceIdentity
	schemaFingerprint string
	dynamicFilter     *external.DynamicFilterDomain
	delegate          external.BatchReader
	opened            bool
}

func (r *reader) Open(ctx context.Context) error {
	if r.delegate != nil {
		if err := r.delegate.Open(ctx); err != nil {
			return err
		}
	}
	r.opened = true
	return nil
}
func (r *reader) Next(ctx context.Context) (external.ExternalBatch, error) {
	if err := ctx.Err(); err != nil {
		return external.ExternalBatch{}, err
	}
	if !r.opened {
		return external.ExternalBatch{}, errors.New("iceberg reader is not open")
	}
	if r.delegate != nil {
		return r.delegate.Next(ctx)
	}
	return external.ExternalBatch{}, io.EOF
}
func (r *reader) Close() error {
	r.opened = false
	if r.delegate != nil {
		return r.delegate.Close()
	}
	return nil
}
func (r *reader) Tasks() []ScanTask { return append([]ScanTask(nil), r.tasks...) }
func (r *reader) SnapshotID() int64 { return r.snapshotID }

func (r *reader) ScanMetrics() external.ScanMetrics {
	var selected int64
	for _, task := range r.tasks {
		selected += int64(len(task.DataFiles))
	}
	metrics := external.ScanMetrics{
		SnapshotID: r.snapshotID, SelectedFiles: selected, PrunedFiles: r.prunedFiles,
		PushedDown: r.pushedDown, Residual: r.residual,
	}
	if provider, ok := r.delegate.(external.ScanMetricsProvider); ok {
		delegateMetrics := provider.ScanMetrics()
		delegateMetrics.SnapshotID = r.snapshotID
		delegateMetrics.SelectedFiles = selected
		delegateMetrics.PrunedFiles = r.prunedFiles
		delegateMetrics.PushedDown = r.pushedDown
		delegateMetrics.Residual = r.residual
		if delegateMetrics.Fallbacks == nil {
			delegateMetrics.Fallbacks = make(map[string]int64)
		}
		metrics = delegateMetrics
	}
	return metrics
}

// ScanDiagnostic publishes the same redacted facts as the bounded parallel
// controller for the connector-native reader path. It is intentionally
// derived from ScanMetrics and never includes object paths or credentials.
func (r *reader) ScanDiagnostic() externalscan.ScanDiagnostic {
	metrics := r.ScanMetrics()
	accepted := []string(nil)
	if metrics.PushedDown != "" {
		accepted = []string{metrics.PushedDown}
	}
	fallbacks := make(map[string]int64, len(metrics.Fallbacks))
	for key, value := range metrics.Fallbacks {
		fallbacks[key] = value
	}
	dynamic := (*externalscan.DynamicFilterDiagnostic)(nil)
	if r.dynamicFilter != nil {
		dynamic = &externalscan.DynamicFilterDiagnostic{
			Representation: string(r.dynamicFilter.Representation), CollectionMode: string(r.dynamicFilter.CollectionMode),
			TransitionReason:          r.dynamicFilter.TransitionReason,
			CollectionDistinctValues:  int64(len(r.dynamicFilter.Values)),
			CollectionSerializedBytes: int64(r.dynamicFilter.SerializedBytes),
			CollectionRangeCount:      int64(len(r.dynamicFilter.Ranges)),
			Completed:                 r.dynamicFilter.Representation != external.DynamicFilterUnknown,
			SplitEnumerationAccepted:  true, RowGroupAccepted: r.delegate != nil,
		}
		if r.dynamicFilter.SnapshotContext != nil {
			dynamic.SnapshotID = r.dynamicFilter.SnapshotContext.SnapshotID
		}
	}
	return externalscan.ScanDiagnostic{
		SourceIdentity: r.sourceIdentity,
		SnapshotID:     strconv.FormatInt(r.snapshotID, 10),
		Pushdown: externalscan.PushdownDiagnostic{
			AcceptedOperations:     accepted,
			ResidualFilter:         metrics.Residual,
			SelectedUnits:          metrics.SelectedFiles + metrics.SelectedRowGroups,
			PrunedUnits:            metrics.PrunedFiles + metrics.PrunedRowGroups,
			RetainedUncertainUnits: metrics.RetainedUncertainRowGroups,
			Rows:                   metrics.Rows, Bytes: metrics.Bytes, Fallbacks: fallbacks, DynamicFilter: dynamic,
		},
		SelectedFiles: metrics.SelectedFiles, PrunedFiles: metrics.PrunedFiles,
		ReadFiles: metrics.ReadFiles, SelectedRowGroups: metrics.SelectedRowGroups,
		PrunedRowGroups:            metrics.PrunedRowGroups,
		RetainedUncertainRowGroups: metrics.RetainedUncertainRowGroups,
		SelectedPages:              metrics.SelectedPages,
		PrunedPages:                metrics.PrunedPages,
		RetainedUncertainPages:     metrics.RetainedUncertainPages,
		Rows:                       metrics.Rows, Bytes: metrics.Bytes, FinalState: externalscan.StateSucceeded,
	}
}

func mapType(icebergType string) (*types.FieldType, error) {
	switch strings.ToLower(icebergType) {
	case "boolean":
		return types.NewFieldType(mysql.TypeTiny), nil
	case "int":
		return types.NewFieldType(mysql.TypeLong), nil
	case "long":
		return types.NewFieldType(mysql.TypeLonglong), nil
	case "float":
		return types.NewFieldType(mysql.TypeFloat), nil
	case "double":
		return types.NewFieldType(mysql.TypeDouble), nil
	case "string":
		return types.NewFieldType(mysql.TypeVarString), nil
	case "binary":
		return types.NewFieldType(mysql.TypeBlob), nil
	default:
		return nil, fmt.Errorf("%w: unsupported Iceberg type %q", ErrInvalidMetadata, icebergType)
	}
}
