// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
)

type Provider struct {
	Catalog   CatalogLoader
	Namespace string
	Table     string
	Manifests ManifestLoader
	Prune     func(ScanTask) bool
	// PartitionPredicates are optional, statement-scoped metadata predicates
	// supplied by the planner. Missing/stale metadata retains the file.
	PartitionPredicates []PartitionPredicate
	// DynamicFilterDomain is statement-scoped and validated against the pinned
	// snapshot before it is used to prune manifest-derived file tasks.
	DynamicFilterDomain           *external.DynamicFilterDomain
	DynamicFilterSplitEnumeration bool
	DynamicFilterRowGroup         bool
	CatalogUUID                   string
	// PinnedSchemaFingerprint is set only for statement-scoped parallel plans
	// built from ExternalObjectContext, where the Catalog schema body is not
	// reloaded at execution time.
	PinnedSchemaFingerprint string
	Store                   externalparquet.ObjectStore
	Decoder                 externalparquet.Decoder
	Retries                 int
}

// ResolveContextInput loads one authoritative table metadata record and
// extracts the statement-start facts needed by ExternalObjectContext. The
// caller should immediately combine the result with a ResolvedExternalTable;
// this method does not authorize a principal or choose a Catalog identity.
func (p *Provider) ResolveContextInput(ctx context.Context, identity external.CatalogIdentity) (external.ExternalObjectContextInput, error) {
	if err := identity.Validate(); err != nil {
		return external.ExternalObjectContextInput{}, err
	}
	if p.Namespace != "" && !namespaceMatches(p.Namespace, identity.Namespace) {
		return external.ExternalObjectContextInput{}, fmt.Errorf("%w: namespace %q does not match identity", external.ErrExternalObjectContextMismatch, p.Namespace)
	}
	if p.Table != "" && p.Table != identity.Table {
		return external.ExternalObjectContextInput{}, fmt.Errorf("%w: table %q does not match identity", external.ErrExternalObjectContextMismatch, p.Table)
	}
	metadata, err := p.load(ctx)
	if err != nil {
		return external.ExternalObjectContextInput{}, err
	}
	return ContextInputFromMetadata(metadata)
}

// ContextInputFromMetadata converts one already-loaded Catalog metadata record
// into the statement-start facts carried by ExternalObjectContext. Keeping
// this conversion separate lets a CatalogStatementResolver adapter use the
// REST CatalogProvider seam directly while the execution Provider retains its
// legacy CatalogLoader compatibility.
func ContextInputFromMetadata(metadata TableMetadata) (external.ExternalObjectContextInput, error) {
	manifestPath := metadata.ManifestLists[metadata.CurrentSnapshot]
	if manifestPath == "" {
		for _, snapshot := range metadata.Snapshots {
			if snapshot.SnapshotID == metadata.CurrentSnapshot {
				manifestPath = snapshot.ManifestList
				break
			}
		}
	}
	if metadata.MetadataLocation == "" || metadata.CurrentSnapshot <= 0 || manifestPath == "" {
		return external.ExternalObjectContextInput{}, fmt.Errorf("%w: pinned metadata is incomplete", ErrInvalidMetadata)
	}
	fingerprint, err := schemaFingerprint(metadata)
	if err != nil {
		return external.ExternalObjectContextInput{}, err
	}
	var schemaColumns []string
	var schemaFieldIDs []int
	var schemaFieldRequired []bool
	for _, schema := range metadata.Schemas {
		if schema.SchemaID != metadata.CurrentSchemaID {
			continue
		}
		schemaColumns = make([]string, 0, len(schema.Fields))
		for _, field := range schema.Fields {
			schemaColumns = append(schemaColumns, field.Name)
			schemaFieldIDs = append(schemaFieldIDs, field.ID)
			schemaFieldRequired = append(schemaFieldRequired, field.Required)
		}
		break
	}
	return external.ExternalObjectContextInput{
		SchemaID:            metadata.CurrentSchemaID,
		PartitionSpecID:     metadata.DefaultSpecID,
		SchemaColumns:       schemaColumns,
		SchemaFieldIDs:      schemaFieldIDs,
		SchemaFieldRequired: schemaFieldRequired,
		SchemaFingerprint:   fingerprint,
		MetadataLocation:    metadata.MetadataLocation,
		SnapshotID:          metadata.CurrentSnapshot,
		ManifestList:        manifestPath,
	}, nil
}

func schemaFingerprint(metadata TableMetadata) (string, error) {
	var schema *Schema
	for i := range metadata.Schemas {
		if metadata.Schemas[i].SchemaID == metadata.CurrentSchemaID {
			schema = &metadata.Schemas[i]
			break
		}
	}
	if schema == nil {
		return "", fmt.Errorf("%w: current schema %d missing", ErrInvalidMetadata, metadata.CurrentSchemaID)
	}
	var canonical strings.Builder
	canonical.WriteString(strconv.Itoa(schema.SchemaID))
	for _, field := range schema.Fields {
		canonical.WriteByte('|')
		canonical.WriteString(strconv.Itoa(field.ID))
		canonical.WriteByte(':')
		canonical.WriteString(field.Name)
		canonical.WriteByte(':')
		canonical.WriteString(strconv.FormatBool(field.Required))
		canonical.WriteByte(':')
		canonical.WriteString(field.Type)
	}
	digest := sha256.Sum256([]byte(canonical.String()))
	return hex.EncodeToString(digest[:]), nil
}

// NewConnectorFactory adapts a configured Iceberg Catalog and manifest loader
// to the server-side external.ConnectorFactory seam. Table identity fields
// come from CREATE EXTERNAL TABLE metadata, while credentials/endpoints stay
// in the embedding server's configuration.
func NewConnectorFactory(catalog CatalogLoader, manifests ManifestLoader) external.ConnectorFactory {
	return NewConnectorFactoryWithReader(catalog, manifests, nil, nil, 0)
}

// NewConnectorFactoryWithReader configures the production object-store and
// Parquet decoder path. The two-argument NewConnectorFactory remains useful
// for metadata-only deployments and deterministic tests.
func NewConnectorFactoryWithReader(catalog CatalogLoader, manifests ManifestLoader, store externalparquet.ObjectStore, decoder externalparquet.Decoder, retries int) external.ConnectorFactory {
	return func(_ context.Context, tableInfo *model.TableInfo) (external.TableProvider, error) {
		if tableInfo == nil {
			return nil, errors.New("iceberg connector requires table metadata")
		}
		if catalog == nil {
			return nil, fmt.Errorf("%w: Catalog is nil", ErrCatalogUnavailable)
		}
		if tableInfo.ExternalNamespace == "" || tableInfo.ExternalTableName == "" {
			return nil, fmt.Errorf("%w: namespace/table is missing", ErrInvalidMetadata)
		}
		return &Provider{
			Catalog: catalog, Namespace: tableInfo.ExternalNamespace,
			Table: tableInfo.ExternalTableName, Manifests: manifests,
			Store: store, Decoder: decoder, Retries: retries,
		}, nil
	}
}

func (p *Provider) ScanPlan() external.ScanMetrics {
	plan := external.ScanMetrics{Residual: "sql-filter"}
	if p.Prune != nil {
		plan.PushedDown = "partition-pruning"
	}
	return plan
}

// CatalogLoader is the narrow seam used by Provider and deterministic tests.
type CatalogLoader interface {
	LoadTable(context.Context, string, string) (TableMetadata, error)
}

func (p *Provider) load(ctx context.Context) (TableMetadata, error) {
	if p.Catalog == nil {
		return TableMetadata{}, fmt.Errorf("%w: REST Catalog is nil", ErrCatalogUnavailable)
	}
	return p.Catalog.LoadTable(ctx, p.Namespace, p.Table)
}

// Schema implements external.SchemaProvider.
func (p *Provider) Schema(ctx context.Context, _ external.ExternalIdentity) ([]*model.ColumnInfo, error) {
	metadata, err := p.load(ctx)
	if err != nil {
		return nil, err
	}
	return p.SchemaFromMetadata(ctx, metadata)
}

// SchemaFromMetadata materializes columns from the already pinned Catalog
// metadata record. It performs no remote I/O, so the schema and snapshot used
// by a statement come from one metadata load.
func (p *Provider) SchemaFromMetadata(_ context.Context, metadata TableMetadata) ([]*model.ColumnInfo, error) {
	return schemaColumnsFromMetadata(metadata)
}

func schemaColumnsFromMetadata(metadata TableMetadata) ([]*model.ColumnInfo, error) {
	for _, schema := range metadata.Schemas {
		if schema.SchemaID != metadata.CurrentSchemaID {
			continue
		}
		columns := make([]*model.ColumnInfo, 0, len(schema.Fields))
		for offset, field := range schema.Fields {
			fieldType, err := mapType(field.Type)
			if err != nil {
				return nil, err
			}
			columns = append(columns, &model.ColumnInfo{
				ID:        int64(field.ID),
				Name:      pmodel.NewCIStr(field.Name),
				Offset:    offset,
				State:     model.StatePublic,
				FieldType: *fieldType,
			})
		}
		return columns, nil
	}
	return nil, fmt.Errorf("%w: current schema %d missing", ErrInvalidMetadata, metadata.CurrentSchemaID)
}

// NewReader implements external.TableProvider. Manifest planning is performed
// once here, so all tasks returned by the reader share one immutable snapshot.
func (p *Provider) NewReader(ctx context.Context, _ *model.TableInfo) (external.BatchReader, error) {
	started := time.Now()
	metadata, err := p.load(ctx)
	external.RecordScanPhase(ctx, external.ScanPhaseCatalog, time.Since(started))
	if err != nil {
		return nil, err
	}
	return p.newReader(ctx, metadata)
}

// NewReaderWithContext builds a reader solely from the immutable context
// selected during statement planning. It deliberately does not call the
// Catalog loader, so a refresh cannot make one statement drift to a newer
// snapshot while workers are opening readers.
func (p *Provider) NewReaderWithContext(ctx context.Context, objectContext external.ExternalObjectContext) (external.BatchReader, error) {
	if err := objectContext.Validate(); err != nil {
		return nil, err
	}
	if p.Namespace != "" && !namespaceMatches(p.Namespace, objectContext.Identity.Namespace) {
		return nil, fmt.Errorf("%w: namespace %q does not match pinned identity", external.ErrExternalObjectContextMismatch, p.Namespace)
	}
	if p.Table != "" && p.Table != objectContext.Identity.Table {
		return nil, fmt.Errorf("%w: table %q does not match pinned identity", external.ErrExternalObjectContextMismatch, p.Table)
	}
	metadata := TableMetadata{
		MetadataLocation: objectContext.MetadataLocation,
		CurrentSnapshot:  objectContext.SnapshotID,
		ManifestLists:    map[int64]string{objectContext.SnapshotID: objectContext.ManifestList},
	}
	if len(objectContext.SchemaColumns) > 0 && len(objectContext.SchemaColumns) == len(objectContext.SchemaFieldIDs) {
		fields := make([]Field, 0, len(objectContext.SchemaColumns))
		for index, name := range objectContext.SchemaColumns {
			fields = append(fields, Field{ID: objectContext.SchemaFieldIDs[index], Name: name})
		}
		metadata.CurrentSchemaID = objectContext.SchemaID
		metadata.Schemas = []Schema{{SchemaID: objectContext.SchemaID, Fields: fields}}
	}
	batchReader, err := p.newReaderWithFieldIDs(ctx, metadata, objectContext.SchemaFieldIDs, objectContext.SchemaFieldRequired)
	if err != nil {
		return nil, err
	}
	if nativeReader, ok := batchReader.(*reader); ok {
		nativeReader.sourceIdentity = externalscan.SourceIdentity{CatalogUUID: objectContext.Identity.CatalogUUID,
			Namespace: append([]string(nil), objectContext.Identity.Namespace...), Table: objectContext.Identity.Table}
		nativeReader.schemaFingerprint = objectContext.SchemaFingerprint
	}
	return batchReader, nil
}

// Capabilities declares the connector-neutral simple predicates that can be
// translated to Iceberg file/Parquet row-group metadata. TiDB still retains
// the complete predicate as a residual condition, so source pushdown is only
// an optimization and never the correctness authority.
func (p *Provider) Capabilities(context.Context, external.ExternalObjectContext) (external.CapabilitySet, error) {
	return external.CapabilitySet{
		Bits: external.CapabilityProjection | external.CapabilityFilter | external.CapabilityLimit | external.CapabilityMetadataPruning | external.CapabilityRowCount | external.CapabilityJoinKeyCollection | external.CapabilityDynamicFilterDomain | external.CapabilityDynamicFilterSplitEnumeration | external.CapabilityDynamicFilterRowGroup,
		FilterOperations: []external.FilterOperation{
			external.FilterEqual,
			external.FilterNotEqual,
			external.FilterLess,
			external.FilterLessEqual,
			external.FilterGreater,
			external.FilterGreaterEqual,
			external.FilterIsNull,
			external.FilterIsNotNull,
		},
		MetadataPruning: []external.MetadataOperation{
			external.MetadataPartition,
			external.MetadataMinMax,
			external.MetadataRowGroup,
		},
	}, nil
}

// RowCount returns an exact row count for the pinned Iceberg snapshot when
// every live data file carries a manifest record_count and no delete files are
// present.  Unknown/unsafe metadata deliberately returns exact=false so the
// caller can fall back to a regular Parquet scan.
func (p *Provider) RowCount(ctx context.Context, objectContext external.ExternalObjectContext) (count int64, exact bool, err error) {
	if err := objectContext.Validate(); err != nil {
		return 0, false, err
	}
	if p.Namespace != "" && !namespaceMatches(p.Namespace, objectContext.Identity.Namespace) {
		return 0, false, fmt.Errorf("%w: namespace %q does not match pinned identity", external.ErrExternalObjectContextMismatch, p.Namespace)
	}
	if p.Table != "" && p.Table != objectContext.Identity.Table {
		return 0, false, fmt.Errorf("%w: table %q does not match pinned identity", external.ErrExternalObjectContextMismatch, p.Table)
	}
	if p.Manifests == nil {
		return 0, false, nil
	}
	metadata := TableMetadata{MetadataLocation: objectContext.MetadataLocation, CurrentSnapshot: objectContext.SnapshotID,
		ManifestLists: map[int64]string{objectContext.SnapshotID: objectContext.ManifestList}}
	tasks, _, _, err := p.planTasks(ctx, metadata)
	if err != nil {
		return 0, false, err
	}
	for _, task := range tasks {
		if task.DeleteFilesPresent || !task.RecordCountKnown {
			return 0, false, nil
		}
		if task.RecordCount < 0 || count > math.MaxInt64-task.RecordCount {
			return 0, false, nil
		}
		count += task.RecordCount
	}
	return count, true, nil
}

// PlannerStats aggregates validated manifest metrics for the pinned snapshot.
// Unknown rows/bytes remain unknown and are surfaced to the conservative
// planner policy rather than converted to zero.
func (p *Provider) PlannerStats(ctx context.Context, objectContext external.ExternalObjectContext) (external.ExternalPlannerStats, error) {
	if err := objectContext.Validate(); err != nil {
		return external.ExternalPlannerStats{}, err
	}
	metadata := TableMetadata{MetadataLocation: objectContext.MetadataLocation, CurrentSnapshot: objectContext.SnapshotID,
		ManifestLists: map[int64]string{objectContext.SnapshotID: objectContext.ManifestList}}
	tasks, _, _, err := p.planTasks(ctx, metadata)
	if err != nil {
		return external.ExternalPlannerStats{}, err
	}
	stats := external.ExternalPlannerStats{FilesSelected: int64(len(tasks)), SnapshotID: strconv.FormatInt(objectContext.SnapshotID, 10), SchemaFingerprint: objectContext.SchemaFingerprint}
	var rows, bytes int64
	rowsKnown, bytesKnown := true, true
	for _, task := range tasks {
		metrics := task.Metrics
		if !metrics.RecordCountKnown {
			rowsKnown = false
		} else if metrics.RecordCount > 0 && rows > math.MaxInt64-metrics.RecordCount {
			rowsKnown = false
		} else if rowsKnown {
			rows += metrics.RecordCount
		}
		if !metrics.FileSizeKnown {
			bytesKnown = false
		} else if metrics.FileSizeBytes > 0 && bytes > math.MaxInt64-metrics.FileSizeBytes {
			bytesKnown = false
		} else if bytesKnown {
			bytes += metrics.FileSizeBytes
		}
	}
	stats.RowsKnown, stats.BytesKnown = rowsKnown, bytesKnown
	if rowsKnown {
		stats.Rows = float64(rows)
	} else {
		stats.UnknownReasons = append(stats.UnknownReasons, "missing_record_count")
	}
	if bytesKnown {
		stats.Bytes = bytes
	} else {
		stats.UnknownReasons = append(stats.UnknownReasons, "missing_file_size")
	}
	stats.MetricProvenance = []string{"manifest"}
	if err := stats.Validate(); err != nil {
		return external.ExternalPlannerStats{}, err
	}
	return stats, nil
}

// PlanParallelScanWithPushdown preserves bounded split execution while passing
// the negotiated projection to each Parquet split reader.
func (p *Provider) PlanParallelScanWithPushdown(ctx context.Context, objectContext external.ExternalObjectContext, negotiated external.NegotiatedPushdown) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error) {
	// Convert only the connector-approved simple conjuncts into metadata
	// predicates. Unsupported/partial expressions remain TiDB residual work;
	// no Catalog lookup is performed while creating this statement-local clone.
	optimizedProvider := *p
	optimizedProvider.PartitionPredicates = parsePartitionPredicates(negotiated.AcceptedFilter)
	optimizedProvider.DynamicFilterDomain = negotiated.DynamicFilterDomain
	optimizedProvider.DynamicFilterSplitEnumeration = negotiated.DynamicFilterSplitAccepted
	optimizedProvider.DynamicFilterRowGroup = negotiated.DynamicFilterRowGroupAccepted
	snapshot, splits, factory, err := optimizedProvider.PlanParallelScan(ctx, objectContext)
	if err != nil {
		return externalscan.PinnedSnapshotContext{}, nil, nil, err
	}
	baseFactory, ok := factory.(icebergSplitReaderFactory)
	if !ok {
		return snapshot, splits, factory, nil
	}
	baseFactory.projection = append([]int(nil), negotiated.AcceptedProjection...)
	baseFactory.rowGroupPredicates = metadataPredicatesFromFilter(negotiated.AcceptedFilter, objectContext.SchemaColumns)
	baseFactory.columnarPredicates = append([]externalparquet.MetadataPredicate(nil), baseFactory.rowGroupPredicates...)
	// Older callers can supply combined filter + limit decisions. A Parquet
	// decoder stops before columnar filtering, even on retained row groups.
	if negotiated.LimitAccepted && negotiated.AcceptedFilter == "" && negotiated.Filter == "" &&
		negotiated.ResidualFilter == "" && negotiated.JoinKeySet == nil && negotiated.DynamicFilterDomain == nil {
		baseFactory.limit = negotiated.AcceptedLimit
	}
	if negotiated.JoinKeySetAccepted && negotiated.JoinKeySet != nil {
		column := -1
		for index, name := range objectContext.SchemaColumns {
			if strings.EqualFold(name, negotiated.JoinKeyColumn) {
				column = index
				break
			}
		}
		for projectedIndex, sourceIndex := range baseFactory.projection {
			if sourceIndex != column {
				continue
			}
			baseFactory.collectionColumn = projectedIndex
			baseFactory.collectionKeys = make(map[int64]struct{}, len(negotiated.JoinKeySet.Values))
			for _, key := range negotiated.JoinKeySet.Values {
				baseFactory.collectionKeys[key] = struct{}{}
			}
			baseFactory.rowGroupPredicates = append(baseFactory.rowGroupPredicates, externalparquet.MetadataPredicate{
				Column: column, Operation: externalparquet.PredicateIn, Value: append([]int64(nil), negotiated.JoinKeySet.Values...),
			})
			break
		}
	}
	if negotiated.DynamicFilterAccepted && negotiated.DynamicFilterDomain != nil {
		domain := negotiated.DynamicFilterDomain
		column := -1
		for index, name := range objectContext.SchemaColumns {
			if strings.EqualFold(name, domain.Column) {
				column = index
				break
			}
		}
		if column >= 0 && len(baseFactory.projection) == 0 {
			baseFactory.collectionColumn = column
		}
		if column >= 0 {
			if negotiated.DynamicFilterRowGroupAccepted {
				baseFactory.dynamicFilter = domain
			}
			for projectedIndex, sourceIndex := range baseFactory.projection {
				if sourceIndex != column {
					continue
				}
				baseFactory.collectionColumn = projectedIndex
				if negotiated.DynamicFilterRowGroupAccepted && domain.Representation == external.DynamicFilterRange && len(domain.Ranges) > 0 {
					baseFactory.rowGroupPredicates = append(baseFactory.rowGroupPredicates,
						externalparquet.MetadataPredicate{Column: column, Operation: externalparquet.PredicateRange, Value: append([]external.DynamicFilterInterval(nil), domain.Ranges...)})
				} else if negotiated.DynamicFilterRowGroupAccepted && domain.Representation == external.DynamicFilterExact && len(domain.Values) > 0 {
					baseFactory.rowGroupPredicates = append(baseFactory.rowGroupPredicates,
						externalparquet.MetadataPredicate{Column: column, Operation: externalparquet.PredicateIn, Value: append([]int64(nil), domain.Values...)})
				}
				break
			}
			if negotiated.DynamicFilterRowGroupAccepted && len(baseFactory.projection) == 0 {
				if domain.Representation == external.DynamicFilterRange && len(domain.Ranges) > 0 {
					baseFactory.rowGroupPredicates = append(baseFactory.rowGroupPredicates,
						externalparquet.MetadataPredicate{Column: column, Operation: externalparquet.PredicateRange, Value: append([]external.DynamicFilterInterval(nil), domain.Ranges...)})
				} else if domain.Representation == external.DynamicFilterExact && len(domain.Values) > 0 {
					baseFactory.rowGroupPredicates = append(baseFactory.rowGroupPredicates,
						externalparquet.MetadataPredicate{Column: column, Operation: externalparquet.PredicateIn, Value: append([]int64(nil), domain.Values...)})
				}
			}
		}
	}
	baseFactory.columnarPredicates = append([]externalparquet.MetadataPredicate(nil), baseFactory.rowGroupPredicates...)
	return snapshot, splits, baseFactory, nil
}
