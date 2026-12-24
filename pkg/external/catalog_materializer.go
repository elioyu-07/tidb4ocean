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

	tableInfo := &model.TableInfo{
		ID:                        stableMaterializedTableID(objectContext.VirtualObjectID),
		Name:                      pmodel.NewCIStr(resolved.Identity.Table),
		State:                     model.StatePublic,
		Version:                   model.CurrLatestTableInfoVersion,
		Columns:                   clonedColumns,
		IsExternal:                true,
		ExternalConnector:         resolved.Catalog.Provider,
		ExternalCatalogProfile:    resolved.Catalog.Name,
		ExternalNamespace:         resolved.Identity.NamespaceKey(),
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
