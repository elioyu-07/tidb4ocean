// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package iceberg implements the first Iceberg REST Catalog TableProvider.
package iceberg

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

var (
	ErrCatalogUnavailable = errors.New("iceberg REST Catalog unavailable")
	ErrCatalogNotFound    = errors.New("iceberg table not found")
	ErrInvalidMetadata    = errors.New("invalid Iceberg table metadata")
	ErrEmptyTable         = errors.New("iceberg table has no current snapshot")
	// Alias the common resolver readiness class so planner callers can classify
	// a missing provider factory without depending on the Iceberg package.
	ErrStatementResolverNotReady = external.ErrCatalogResolverNotReady
)

// TableMetadata is the subset of Iceberg metadata required by the MVP.
type TableMetadata struct {
	MetadataLocation string           `json:"metadata-location,omitempty"`
	CurrentSchemaID  int              `json:"current-schema-id"`
	Schemas          []Schema         `json:"schemas"`
	CurrentSnapshot  int64            `json:"current-snapshot-id"`
	Snapshots        []Snapshot       `json:"snapshots"`
	ManifestLists    map[int64]string `json:"-"`
}

type catalogResponse struct {
	MetadataLocation string        `json:"metadata-location"`
	Metadata         TableMetadata `json:"metadata"`
}

type Schema struct {
	SchemaID int     `json:"schema-id"`
	Fields   []Field `json:"fields"`
}

type Field struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Type     string `json:"type"`
}

type Snapshot struct {
	SnapshotID   int64  `json:"snapshot-id"`
	ManifestList string `json:"manifest-list"`
}

// TableIdentifier is a remote Catalog table name returned by list-tables.
type TableIdentifier struct {
	Namespace []string `json:"namespace"`
	Name      string   `json:"name"`
}

type configResponse struct {
	Defaults  map[string]string `json:"defaults"`
	Overrides map[string]string `json:"overrides"`
}

type namespaceListResponse struct {
	Namespaces    [][]string `json:"namespaces"`
	NextPageToken string     `json:"next-page-token"`
}

type tableListResponse struct {
	Identifiers   []TableIdentifier `json:"identifiers"`
	NextPageToken string            `json:"next-page-token"`
}

// RESTCatalog loads Iceberg table metadata using the REST Catalog protocol.
type RESTCatalog struct {
	BaseURL    string
	Prefix     string
	HTTPClient *http.Client
}

func (c *RESTCatalog) LoadTable(ctx context.Context, namespace, table string) (TableMetadata, error) {
	return c.LoadTablePath(ctx, []string{namespace}, table)
}

// LoadConfig discovers the REST Catalog server prefix. Callers may set Prefix
// directly for deployments that configure it out of band.
func (c *RESTCatalog) LoadConfig(ctx context.Context) error {
	var payload configResponse
	if err := c.getJSON(ctx, "/v1/config", nil, &payload); err != nil {
		return err
	}
	if prefix, ok := payload.Overrides["prefix"]; ok {
		c.Prefix = strings.Trim(prefix, "/")
	} else if prefix, ok := payload.Defaults["prefix"]; ok {
		c.Prefix = strings.Trim(prefix, "/")
	}
	return nil
}

// ListNamespaces returns all namespace paths, following REST pagination.
func (c *RESTCatalog) ListNamespaces(ctx context.Context) ([][]string, error) {
	var result [][]string
	var token string
	for {
		query := url.Values{}
		if token != "" {
			query.Set("page-token", token)
		}
		var payload namespaceListResponse
		if err := c.getJSON(ctx, c.endpoint("namespaces"), query, &payload); err != nil {
			return nil, err
		}
		for _, namespace := range payload.Namespaces {
			if len(namespace) == 0 {
				return nil, fmt.Errorf("%w: empty namespace", ErrInvalidMetadata)
			}
			result = append(result, append([]string(nil), namespace...))
		}
		if payload.NextPageToken == "" {
			return result, nil
		}
		if payload.NextPageToken == token {
			return nil, fmt.Errorf("%w: repeated namespace page token", ErrInvalidMetadata)
		}
		token = payload.NextPageToken
	}
}

// ListTables returns all table identifiers under one namespace path.
func (c *RESTCatalog) ListTables(ctx context.Context, namespace []string) ([]TableIdentifier, error) {
	namespacePath, err := encodeNamespacePath(namespace)
	if err != nil {
		return nil, err
	}
	var result []TableIdentifier
	var token string
	for {
		query := url.Values{}
		if token != "" {
			query.Set("page-token", token)
		}
		var payload tableListResponse
		path := c.endpoint("namespaces", namespacePath, "tables")
		if err := c.getJSON(ctx, path, query, &payload); err != nil {
			return nil, err
		}
		for _, table := range payload.Identifiers {
			if table.Name == "" || len(table.Namespace) == 0 {
				return nil, fmt.Errorf("%w: table identifier is incomplete", ErrInvalidMetadata)
			}
			table.Namespace = append([]string(nil), table.Namespace...)
			result = append(result, table)
		}
		if payload.NextPageToken == "" {
			return result, nil
		}
		if payload.NextPageToken == token {
			return nil, fmt.Errorf("%w: repeated table page token", ErrInvalidMetadata)
		}
		token = payload.NextPageToken
	}
}

// LoadTablePath loads a table under a potentially multi-level namespace.
func (c *RESTCatalog) LoadTablePath(ctx context.Context, namespace []string, table string) (TableMetadata, error) {
	namespacePath, err := encodeNamespacePath(namespace)
	if err != nil {
		return TableMetadata{}, err
	}
	if table == "" {
		return TableMetadata{}, fmt.Errorf("%w: table name is empty", ErrInvalidMetadata)
	}
	path := c.endpoint("namespaces", namespacePath, "tables", url.PathEscape(table))
	var payload catalogResponse
	if err := c.getJSON(ctx, path, nil, &payload); err != nil {
		return TableMetadata{}, err
	}
	metadata := payload.Metadata
	metadata.MetadataLocation = payload.MetadataLocation
	if len(metadata.Schemas) == 0 {
		return TableMetadata{}, fmt.Errorf("%w: schema missing", ErrInvalidMetadata)
	}
	if metadata.CurrentSnapshot <= 0 {
		return TableMetadata{}, fmt.Errorf("%w: %w", ErrInvalidMetadata, ErrEmptyTable)
	}
	foundSnapshot := false
	for _, snapshot := range metadata.Snapshots {
		if snapshot.SnapshotID == metadata.CurrentSnapshot {
			foundSnapshot = true
			metadata.ManifestLists = map[int64]string{snapshot.SnapshotID: snapshot.ManifestList}
			break
		}
	}
	if !foundSnapshot {
		return TableMetadata{}, fmt.Errorf("%w: current snapshot %d missing", ErrInvalidMetadata, metadata.CurrentSnapshot)
	}
	return metadata, nil
}

// CatalogProvider is the remote metadata seam consumed by CatalogResolver.
type CatalogProvider interface {
	LoadTablePath(context.Context, []string, string) (TableMetadata, error)
	ListNamespaces(context.Context) ([][]string, error)
	ListTables(context.Context, []string) ([]TableIdentifier, error)
}

var _ CatalogProvider = (*RESTCatalog)(nil)

// SchemaFromMetadata materializes columns from an already pinned metadata
// record. Keeping this on RESTCatalog lets the Catalog-native resolver use the
// same provider instance for remote identity, schema materialization, and
// snapshot pinning without performing a second metadata load.
func (c *RESTCatalog) SchemaFromMetadata(_ context.Context, metadata TableMetadata) ([]*model.ColumnInfo, error) {
	return schemaColumnsFromMetadata(metadata)
}

func (c *RESTCatalog) endpoint(parts ...string) string {
	path := "/v1"
	if prefix := strings.Trim(c.Prefix, "/"); prefix != "" {
		path += "/" + prefix
	}
	for _, part := range parts {
		path += "/" + part
	}
	return path
}

func encodeNamespacePath(namespace []string) (string, error) {
	if len(namespace) == 0 {
		return "", fmt.Errorf("%w: namespace is empty", ErrInvalidMetadata)
	}
	parts := make([]string, 0, len(namespace))
	for _, segment := range namespace {
		if segment == "" {
			return "", fmt.Errorf("%w: namespace segment is empty", ErrInvalidMetadata)
		}
		parts = append(parts, url.PathEscape(segment))
	}
	return strings.Join(parts, "."), nil
}

func (c *RESTCatalog) getJSON(ctx context.Context, path string, query url.Values, target any) error {
	base := strings.TrimRight(c.BaseURL, "/")
	requestURL := base + path
	if len(query) > 0 {
		requestURL += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrCatalogUnavailable, err)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrCatalogUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrCatalogNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%w: HTTP %d", ErrCatalogUnavailable, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidMetadata, err)
	}
	return nil
}

// Provider resolves one Iceberg table and fixes its latest snapshot when a
// statement opens a reader.
type Provider struct {
	Catalog   CatalogLoader
	Namespace string
	Table     string
	Manifests ManifestLoader
	Prune     func(ScanTask) bool
	// PartitionPredicates are optional, statement-scoped metadata predicates
	// supplied by the planner. Missing/stale metadata retains the file.
	PartitionPredicates []PartitionPredicate
	CatalogUUID         string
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
	for _, schema := range metadata.Schemas {
		if schema.SchemaID != metadata.CurrentSchemaID {
			continue
		}
		schemaColumns = make([]string, 0, len(schema.Fields))
		for _, field := range schema.Fields {
			schemaColumns = append(schemaColumns, field.Name)
		}
		break
	}
	return external.ExternalObjectContextInput{
		SchemaID:          metadata.CurrentSchemaID,
		SchemaColumns:     schemaColumns,
		SchemaFingerprint: fingerprint,
		MetadataLocation:  metadata.MetadataLocation,
		SnapshotID:        metadata.CurrentSnapshot,
		ManifestList:      manifestPath,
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
	batchReader, err := p.newReader(ctx, metadata)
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
		Bits: external.CapabilityProjection | external.CapabilityFilter | external.CapabilityLimit | external.CapabilityMetadataPruning | external.CapabilityRowCount | external.CapabilityJoinKeyCollection,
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

// PlanParallelScanWithPushdown preserves bounded split execution while passing
// the negotiated projection to each Parquet split reader.
func (p *Provider) PlanParallelScanWithPushdown(ctx context.Context, objectContext external.ExternalObjectContext, negotiated external.NegotiatedPushdown) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error) {
	// Convert only the connector-approved simple conjuncts into metadata
	// predicates. Unsupported/partial expressions remain TiDB residual work;
	// no Catalog lookup is performed while creating this statement-local clone.
	optimizedProvider := *p
	optimizedProvider.PartitionPredicates = parsePartitionPredicates(negotiated.AcceptedFilter)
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
	baseFactory.limit = negotiated.AcceptedLimit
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
	return snapshot, splits, baseFactory, nil
}

func metadataPredicatesFromFilter(filter string, schemaColumns []string) []externalparquet.MetadataPredicate {
	columns := make(map[string]int, len(schemaColumns))
	for index, name := range schemaColumns {
		columns[strings.ToLower(name)] = index
	}
	partitionPredicates := parsePartitionPredicates(filter)
	result := make([]externalparquet.MetadataPredicate, 0, len(partitionPredicates))
	for _, predicate := range partitionPredicates {
		column := strings.ToLower(predicate.Column)
		if dot := strings.LastIndexByte(column, '.'); dot >= 0 {
			column = column[dot+1:]
		}
		column = strings.Trim(column, "`")
		index, ok := columns[column]
		if !ok && strings.HasPrefix(column, "column#") {
			if parsed, err := strconv.Atoi(strings.TrimPrefix(column, "column#")); err == nil && parsed >= 0 {
				index, ok = parsed, true
			}
		}
		if !ok {
			continue
		}
		operation, ok := metadataPredicateOperation(predicate.Operation)
		if !ok {
			continue
		}
		result = append(result, externalparquet.MetadataPredicate{Column: index, Operation: operation, Value: predicate.Value})
	}
	return result
}

func metadataPredicateOperation(operation string) (externalparquet.PredicateOperation, bool) {
	switch strings.ToLower(operation) {
	case "equal":
		return externalparquet.PredicateEqual, true
	case "not_equal":
		return externalparquet.PredicateNotEqual, true
	case "less":
		return externalparquet.PredicateLess, true
	case "less_equal":
		return externalparquet.PredicateLessEqual, true
	case "greater":
		return externalparquet.PredicateGreater, true
	case "greater_equal":
		return externalparquet.PredicateGreaterEqual, true
	case "is_null":
		return externalparquet.PredicateIsNull, true
	case "is_not_null":
		return externalparquet.PredicateIsNotNull, true
	default:
		return "", false
	}
}

func parsePartitionPredicates(filter string) []PartitionPredicate {
	filter = strings.TrimSpace(filter)
	if filter == "" {
		return nil
	}
	parts := strings.Split(filter, " AND ")
	predicates := make([]PartitionPredicate, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		upper := strings.ToUpper(part)
		operation := ""
		var column, raw string
		for _, candidate := range []struct{ token, op string }{{" IS NOT NULL", "is_not_null"}, {" IS NULL", "is_null"}, {">=", "greater_equal"}, {"<=", "less_equal"}, {"!=", "not_equal"}, {"<>", "not_equal"}, {"=", "equal"}, {">", "greater"}, {"<", "less"}} {
			if index := strings.Index(upper, candidate.token); index >= 0 {
				column, raw, operation = strings.TrimSpace(part[:index]), strings.TrimSpace(part[index+len(candidate.token):]), candidate.op
				break
			}
		}
		if column == "" || operation == "" {
			continue
		}
		value := parsePartitionLiteral(raw)
		column = strings.Trim(column, "`")
		if dot := strings.LastIndexByte(column, '.'); dot >= 0 {
			column = column[dot+1:]
		}
		predicates = append(predicates, PartitionPredicate{Column: column, Operation: operation, Value: value})
	}
	return predicates
}

func parsePartitionLiteral(value string) any {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	if strings.EqualFold(value, "NULL") {
		return nil
	}
	if len(value) >= 2 && ((value[0] == '\'' && value[len(value)-1] == '\'') || (value[0] == '"' && value[len(value)-1] == '"')) {
		return value[1 : len(value)-1]
	}
	if parsed, err := strconv.ParseInt(value, 10, 64); err == nil {
		return parsed
	}
	if parsed, err := strconv.ParseFloat(value, 64); err == nil {
		return parsed
	}
	return value
}

// PlanParallelScan creates one connector-neutral file split per selected data
// file from the immutable statement context. It does not reload the Catalog.
func (p *Provider) PlanParallelScan(ctx context.Context, objectContext external.ExternalObjectContext) (externalscan.PinnedSnapshotContext, []externalscan.ScanSplit, externalscan.SplitReaderFactory, error) {
	if err := objectContext.Validate(); err != nil {
		return externalscan.PinnedSnapshotContext{}, nil, nil, err
	}
	if p.Namespace != "" && !namespaceMatches(p.Namespace, objectContext.Identity.Namespace) {
		return externalscan.PinnedSnapshotContext{}, nil, nil, fmt.Errorf("%w: namespace %q does not match pinned identity", external.ErrExternalObjectContextMismatch, p.Namespace)
	}
	if p.Table != "" && p.Table != objectContext.Identity.Table {
		return externalscan.PinnedSnapshotContext{}, nil, nil, fmt.Errorf("%w: table %q does not match pinned identity", external.ErrExternalObjectContextMismatch, p.Table)
	}
	metadata := TableMetadata{MetadataLocation: objectContext.MetadataLocation, CurrentSnapshot: objectContext.SnapshotID,
		ManifestLists: map[int64]string{objectContext.SnapshotID: objectContext.ManifestList}}
	planningProvider := *p
	planningProvider.PinnedSchemaFingerprint = objectContext.SchemaFingerprint
	tasks, _, _, err := planningProvider.planTasks(ctx, metadata)
	if err != nil {
		return externalscan.PinnedSnapshotContext{}, nil, nil, err
	}
	virtualObjectID := stableVirtualObjectID(objectContext.VirtualObjectID)
	identity := externalscan.SourceIdentity{CatalogUUID: objectContext.Identity.CatalogUUID,
		Namespace: append([]string(nil), objectContext.Identity.Namespace...), Table: objectContext.Identity.Table}
	snapshot := externalscan.PinnedSnapshotContext{SourceIdentity: identity, VirtualObjectID: virtualObjectID,
		SchemaFingerprint: objectContext.SchemaFingerprint, SnapshotID: strconv.FormatInt(objectContext.SnapshotID, 10),
		ManifestList: objectContext.ManifestList}
	files := make(map[string]string)
	var splits []externalscan.ScanSplit
	fileIndex := 0
	for _, task := range tasks {
		for _, path := range task.DataFiles {
			splitID := stableSplitID(objectContext.SnapshotID, task.Manifest, path, fileIndex)
			files[splitID] = path
			splits = append(splits, externalscan.ScanSplit{ContractVersion: externalscan.CurrentContractVersion,
				SplitID: splitID, SourceIdentity: identity, VirtualObjectID: virtualObjectID,
				SchemaFingerprint: objectContext.SchemaFingerprint, SnapshotID: snapshot.SnapshotID,
				ManifestList: objectContext.ManifestList, Range: externalscan.FileRange{Path: path},
				AuthorizationRef: nonEmptyAuthorizationRef(objectContext), ResultOwner: splitID})
			fileIndex++
		}
	}
	return snapshot, splits, icebergSplitReaderFactory{provider: p, files: files}, nil
}

func nonEmptyAuthorizationRef(objectContext external.ExternalObjectContext) string {
	if objectContext.CredentialProfile != "" {
		return objectContext.CredentialProfile
	}
	return "catalog-context"
}

func stableVirtualObjectID(value string) int64 {
	digest := sha256.Sum256([]byte("virtual-object-v1|" + value))
	result := int64(binary.BigEndian.Uint64(digest[:8]) &^ (uint64(1) << 63))
	if result == 0 {
		return 1
	}
	return result
}

func stableSplitID(snapshot int64, manifest, path string, index int) string {
	digest := sha256.Sum256([]byte(fmt.Sprintf("iceberg-file-split-v1|%d|%s|%s|%d", snapshot, manifest, path, index)))
	return "file-v1-" + hex.EncodeToString(digest[:12])
}

type icebergSplitReaderFactory struct {
	provider           *Provider
	files              map[string]string
	projection         []int
	rowGroupPredicates []externalparquet.MetadataPredicate
	limit              int64
	collectionColumn   int
	collectionKeys     map[int64]struct{}
}

func (f icebergSplitReaderFactory) NewSplitReader(_ context.Context, split externalscan.ScanSplit) (externalscan.SplitReader, error) {
	fileRange, ok := split.Range.(externalscan.FileRange)
	if !ok {
		return nil, fmt.Errorf("%w: expected file range for split %s", externalscan.ErrUnsupportedRange, split.SplitID)
	}
	path := f.files[split.SplitID]
	if path == "" {
		path = fileRange.Path
	}
	if path != fileRange.Path {
		return nil, fmt.Errorf("%w: split file path mismatch", externalscan.ErrIdentityMismatch)
	}
	if f.provider.Store == nil || f.provider.Decoder == nil {
		return nil, errors.New("Iceberg split reader requires object store and decoder")
	}
	reader := externalparquet.NewReaderWithPushdown(f.provider.Store, []string{path}, externalparquet.PushdownOptions{
		Projection:         f.projection,
		RowGroupPredicates: f.rowGroupPredicates,
		Limit:              f.limit,
		CollectionColumn:   f.collectionColumn,
		CollectionKeys:     f.collectionKeys,
		PreserveColumnar:   true,
	}, f.provider.Decoder, f.provider.Retries)
	return parquetSplitReader{reader: reader, split: split}, nil
}

type parquetSplitReader struct {
	reader external.BatchReader
	split  externalscan.ScanSplit
}

func (r parquetSplitReader) Open(ctx context.Context, split externalscan.ScanSplit) error {
	if split.SplitID != r.split.SplitID || split.SnapshotID != r.split.SnapshotID {
		return externalscan.ErrSnapshotMismatch
	}
	return r.reader.Open(ctx)
}

func (r parquetSplitReader) Next(ctx context.Context) (externalscan.ExternalBatch, error) {
	batch, err := r.reader.Next(ctx)
	if err != nil {
		return externalscan.ExternalBatch{}, err
	}
	rows := any(batch.Rows)
	if batch.Columnar != nil {
		rows = batch.Columnar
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
	}
	if p.Store != nil && p.Decoder != nil {
		files := make([]string, 0, selectedFileCount(tasks))
		for _, task := range tasks {
			files = append(files, task.DataFiles...)
		}
		options := externalparquet.PushdownOptions{}
		result.delegate = externalparquet.NewReaderWithPushdown(p.Store, files, options, p.Decoder, p.Retries)
	}
	return result, nil
}

func (p *Provider) planTasks(ctx context.Context, metadata TableMetadata) ([]ScanTask, int64, string, error) {
	manifestPath := metadata.ManifestLists[metadata.CurrentSnapshot]
	if manifestPath == "" {
		return nil, 0, "", fmt.Errorf("%w: manifest list missing for snapshot %d", ErrInvalidMetadata, metadata.CurrentSnapshot)
	}
	started := time.Now()
	var err error
	var tasks []ScanTask
	if p.Manifests != nil {
		started = time.Now()
		tasks, err = p.Manifests.Plan(ctx, metadata.CurrentSnapshot, manifestPath)
		external.RecordScanPhase(ctx, external.ScanPhaseManifest, time.Since(started))
		if err != nil {
			return nil, 0, "", err
		}
	}
	allTasks := tasks
	started = time.Now()
	tasks = PruneTasks(tasks, p.Prune)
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
		optimized, _, pruneErr := EvaluateTaskPruning(tasks, p.PartitionPredicates, identity, strconv.FormatInt(metadata.CurrentSnapshot, 10), schemaHash)
		if pruneErr != nil {
			return nil, 0, "", pruneErr
		}
		tasks = optimized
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

func selectedFileCount(tasks []ScanTask) int {
	count := 0
	for _, task := range tasks {
		count += len(task.DataFiles)
	}
	return count
}

// ScanTask is deterministic work derived from one fixed snapshot.
type ScanTask struct {
	SnapshotID         string         `json:"snapshot_id"`
	Manifest           string         `json:"manifest"`
	DataFiles          []string       `json:"data_files"`
	RecordCount        int64          `json:"record_count,omitempty"`
	RecordCountKnown   bool           `json:"record_count_known,omitempty"`
	DeleteFilesPresent bool           `json:"delete_files_present,omitempty"`
	PartitionValues    map[string]any `json:"partition_values,omitempty"`
	LowerBounds        map[string]any `json:"lower_bounds,omitempty"`
	UpperBounds        map[string]any `json:"upper_bounds,omitempty"`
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
	return externalscan.ScanDiagnostic{
		SourceIdentity: r.sourceIdentity,
		SnapshotID:     strconv.FormatInt(r.snapshotID, 10),
		Pushdown: externalscan.PushdownDiagnostic{
			AcceptedOperations:     accepted,
			ResidualFilter:         metrics.Residual,
			SelectedUnits:          metrics.SelectedFiles + metrics.SelectedRowGroups,
			PrunedUnits:            metrics.PrunedFiles + metrics.PrunedRowGroups,
			RetainedUncertainUnits: metrics.RetainedUncertainRowGroups,
			Rows:                   metrics.Rows, Bytes: metrics.Bytes, Fallbacks: fallbacks,
		},
		SelectedFiles: metrics.SelectedFiles, PrunedFiles: metrics.PrunedFiles,
		ReadFiles: metrics.ReadFiles, SelectedRowGroups: metrics.SelectedRowGroups,
		PrunedRowGroups:            metrics.PrunedRowGroups,
		RetainedUncertainRowGroups: metrics.RetainedUncertainRowGroups,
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
