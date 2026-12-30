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
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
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

// statement opens a reader.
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
		SchemaID: objectContext.SchemaID, PartitionSpecID: objectContext.PartitionSpecID, SchemaFingerprint: objectContext.SchemaFingerprint, SnapshotID: strconv.FormatInt(objectContext.SnapshotID, 10),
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
				SchemaID:          objectContext.SchemaID,
				PartitionSpecID:   objectContext.PartitionSpecID,
				SchemaFingerprint: objectContext.SchemaFingerprint, SnapshotID: snapshot.SnapshotID,
				ManifestList: objectContext.ManifestList, Range: externalscan.FileRange{Path: path},
				AuthorizationRef: nonEmptyAuthorizationRef(objectContext), ResultOwner: splitID})
			fileIndex++
		}
	}
	return snapshot, splits, icebergSplitReaderFactory{provider: p, files: files, fieldIDs: append([]int(nil), objectContext.SchemaFieldIDs...), fieldRequired: append([]bool(nil), objectContext.SchemaFieldRequired...)}, nil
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
	fieldIDs           []int
	fieldRequired      []bool
	projection         []int
	rowGroupPredicates []externalparquet.MetadataPredicate
	columnarPredicates []externalparquet.MetadataPredicate
	limit              int64
	collectionColumn   int
	collectionKeys     map[int64]struct{}
	dynamicFilter      *external.DynamicFilterDomain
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
		SnapshotID:         split.SnapshotID,
		RowGroupPredicates: f.rowGroupPredicates,
		ColumnarPredicates: f.columnarPredicates,
		Limit:              f.limit,
		CollectionColumn:   f.collectionColumn,
		CollectionKeys:     f.collectionKeys,
		DynamicFilter:      f.dynamicFilter,
		FieldIDs:           append([]int(nil), f.fieldIDs...),
		FieldRequired:      append([]bool(nil), f.fieldRequired...),
		PreserveColumnar:   true,
	}, f.provider.Decoder, f.provider.Retries)
	return parquetSplitReader{reader: reader, split: split}, nil
}
