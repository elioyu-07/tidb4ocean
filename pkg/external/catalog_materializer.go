// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"

	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
)

// MaterializedExternalTable is the dynamic logical-table view used by the
// planner. TableInfo is a TiDB-compatible schema carrier; VirtualObjectID and
// ObjectContext remain the authoritative Catalog identity and pinned runtime
// payload.
type MaterializedExternalTable struct {
	TableInfo       *model.TableInfo
	VirtualObjectID string
	ObjectContext   ExternalObjectContext
}

// MaterializedCatalogTableStore keeps statement-local dynamic table views out
// of persistent InfoSchema. The session owns this store; entries are replaced
// on refresh and never become local DDL objects.
type MaterializedCatalogTableStore struct {
	mu     sync.RWMutex
	tables map[string]MaterializedExternalTable
}

func NewMaterializedCatalogTableStore() *MaterializedCatalogTableStore {
	return &MaterializedCatalogTableStore{tables: make(map[string]MaterializedExternalTable)}
}

func (s *MaterializedCatalogTableStore) Put(table MaterializedExternalTable) error {
	if s == nil || table.TableInfo == nil {
		return fmt.Errorf("%w: materialized table store is nil", ErrExternalObjectContextInvalid)
	}
	key := materializedTableKey(table.TableInfo.ExternalCatalogProfile, table.TableInfo.ExternalNamespace, table.TableInfo.ExternalTableName)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tables == nil {
		s.tables = make(map[string]MaterializedExternalTable)
	}
	s.tables[key] = table
	return nil
}

func (s *MaterializedCatalogTableStore) Get(catalog, namespace, table string) (MaterializedExternalTable, bool) {
	if s == nil {
		return MaterializedExternalTable{}, false
	}
	s.mu.RLock()
	materialized, ok := s.tables[materializedTableKey(catalog, namespace, table)]
	s.mu.RUnlock()
	return materialized, ok
}

// Clear drops statement-local materializations so the next statement resolves
// a fresh pinned Catalog snapshot after an explicit REFRESH.
func (s *MaterializedCatalogTableStore) Clear() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.tables = make(map[string]MaterializedExternalTable)
	s.mu.Unlock()
}

type MaterializedCatalogTableStoreKey struct{}

func (MaterializedCatalogTableStoreKey) String() string {
	return "external.materialized_catalog_tables"
}

func SetMaterializedCatalogTableStore(ctx interface{ SetValue(fmt.Stringer, any) }, store *MaterializedCatalogTableStore) {
	if ctx != nil {
		ctx.SetValue(MaterializedCatalogTableStoreKey{}, store)
	}
}

func MaterializedCatalogTableStoreFromContext(ctx interface{ Value(fmt.Stringer) any }) *MaterializedCatalogTableStore {
	if ctx == nil {
		return nil
	}
	store, _ := ctx.Value(MaterializedCatalogTableStoreKey{}).(*MaterializedCatalogTableStore)
	return store
}

func materializedTableKey(catalog, namespace, table string) string {
	return catalog + "\x00" + namespace + "\x00" + table
}

// MaterializeExternalTable converts one resolved Catalog identity, pinned
// metadata facts, and authoritative columns into a read-only logical table.
// It never persists a local DDL object and never accepts secrets. Iceberg field
// IDs must already be present in ColumnInfo.ID; duplicate IDs/names fail closed.
func MaterializeExternalTable(resolved ResolvedExternalTable, input ExternalObjectContextInput, columns []*model.ColumnInfo) (MaterializedExternalTable, error) {
	if len(columns) == 0 {
		return MaterializedExternalTable{}, fmt.Errorf("%w: external schema is empty", ErrExternalObjectContextInvalid)
	}
	objectContext, err := NewExternalObjectContextFromResolvedTable(resolved, input)
	if err != nil {
		return MaterializedExternalTable{}, err
	}
	seenIDs := make(map[int64]struct{}, len(columns))
	seenNames := make(map[string]struct{}, len(columns))
	clonedColumns := make([]*model.ColumnInfo, 0, len(columns))
	for offset, column := range columns {
		if column == nil || column.ID <= 0 || column.Name.O == "" {
			return MaterializedExternalTable{}, fmt.Errorf("%w: invalid external column at offset %d", ErrExternalObjectContextInvalid, offset)
		}
		if _, exists := seenIDs[column.ID]; exists {
			return MaterializedExternalTable{}, fmt.Errorf("%w: duplicate external field ID %d", ErrExternalObjectContextInvalid, column.ID)
		}
		nameKey := strings.ToLower(column.Name.O)
		if _, exists := seenNames[nameKey]; exists {
			return MaterializedExternalTable{}, fmt.Errorf("%w: duplicate external column %q", ErrExternalObjectContextInvalid, column.Name.O)
		}
		seenIDs[column.ID] = struct{}{}
		seenNames[nameKey] = struct{}{}
		clone := *column
		clone.Offset = offset
		clonedColumns = append(clonedColumns, &clone)
	}

	namespaceName := resolved.Identity.NamespaceKey()
	if len(resolved.Identity.Namespace) == 1 {
		namespaceName = resolved.Identity.Namespace[0]
	}
	tableInfo := &model.TableInfo{
		ID:                        stableMaterializedTableID(objectContext.VirtualObjectID),
		Name:                      pmodel.NewCIStr(resolved.Identity.Table),
		State:                     model.StatePublic,
		Version:                   model.CurrLatestTableInfoVersion,
		Columns:                   clonedColumns,
		IsExternal:                true,
		ExternalConnector:         resolved.Catalog.Provider,
		ExternalCatalogProfile:    resolved.Catalog.Name,
		ExternalNamespace:         namespaceName,
		ExternalTableName:         resolved.Identity.Table,
		ExternalCredentialProfile: resolved.Catalog.CredentialProfile,
	}
	return MaterializedExternalTable{
		TableInfo:       tableInfo,
		VirtualObjectID: objectContext.VirtualObjectID,
		ObjectContext:   objectContext,
	}, nil
}

func stableMaterializedTableID(virtualObjectID string) int64 {
	digest := sha256.Sum256([]byte("catalog-materialized-table-v1\x00" + virtualObjectID))
	id := int64(binary.BigEndian.Uint64(digest[:8]) & (1<<63 - 1))
	if id == 0 {
		return 1
	}
	return id
}
