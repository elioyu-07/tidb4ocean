// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// TableMetadata is the subset of Iceberg metadata required by the MVP.
type TableMetadata struct {
	FormatVersion    int                    `json:"format-version,omitempty"`
	MetadataLocation string                 `json:"metadata-location,omitempty"`
	CurrentSchemaID  int                    `json:"current-schema-id"`
	Schemas          []Schema               `json:"schemas"`
	DefaultSpecID    int                    `json:"default-spec-id,omitempty"`
	PartitionSpecs   []IcebergPartitionSpec `json:"partition-specs,omitempty"`
	CurrentSnapshot  int64                  `json:"current-snapshot-id"`
	Snapshots        []Snapshot             `json:"snapshots"`
	ManifestLists    map[int64]string       `json:"-"`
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
	SnapshotID      int64  `json:"snapshot-id"`
	ManifestList    string `json:"manifest-list"`
	SchemaID        int    `json:"schema-id,omitempty"`
	SequenceNumber  int64  `json:"sequence-number,omitempty"`
	TimestampMillis int64  `json:"timestamp-ms,omitempty"`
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
	// Manifests is optional for metadata-only Catalog operations. The server
	// runtime wires the same Avro loader used by the execution Provider here so
	// statement-start planner stats can aggregate the pinned snapshot's
	// manifest record/file metrics without importing Iceberg into generic
	// planner code.
	Manifests ManifestLoader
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
	if metadata.FormatVersion > 3 {
		return TableMetadata{}, fmt.Errorf("%w: %d", ErrUnsupportedFormatVersion, metadata.FormatVersion)
	}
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

// PlannerStats exposes source-neutral row/byte facts for Catalog-native
// planning. RESTCatalog is the Catalog resolver provider, while Provider is
// the execution implementation; delegate to the latter with the exact pinned
// context so both paths use the same manifest decoding and fail-closed rules.
func (c *RESTCatalog) PlannerStats(ctx context.Context, objectContext external.ExternalObjectContext) (external.ExternalPlannerStats, error) {
	if c == nil || c.Manifests == nil {
		return external.ExternalPlannerStats{}, nil
	}
	provider := &Provider{
		Namespace: strings.Join(objectContext.Identity.Namespace, "."),
		Table:     objectContext.Identity.Table,
		Manifests: c.Manifests,
	}
	return provider.PlannerStats(ctx, objectContext)
}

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
