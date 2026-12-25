// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"fmt"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
)

// Decision is the safe disposition of one file or row-group unit.
type Decision string

const (
	DecisionSelected          Decision = "selected"
	DecisionPruned            Decision = "pruned"
	DecisionRetainedUncertain Decision = "retained_uncertain"
)

// MetadataSource identifies the proof used by a pruning decision.
type MetadataSource string

const (
	MetadataPartition  MetadataSource = "partition"
	MetadataMinMax     MetadataSource = "minmax"
	MetadataRowGroup   MetadataSource = "row_group"
	MetadataDictionary MetadataSource = "dictionary"
	MetadataBloom      MetadataSource = "bloom"
	MetadataPageIndex  MetadataSource = "page_index"
)

// PruningDecision records one statement-scoped decision. A pruned decision is
// valid only when its identity, schema, and Snapshot bindings are present.
type PruningDecision struct {
	UnitID               string
	Decision             Decision
	MetadataSource       MetadataSource
	PredicateFingerprint string
	Reason               string
	SourceIdentity       externalscan.SourceIdentity
	SnapshotID           string
	SchemaFingerprint    string
}

func (d PruningDecision) Validate() error {
	if d.UnitID == "" || d.PredicateFingerprint == "" || d.Reason == "" {
		return fmt.Errorf("%w: pruning decision fields are incomplete", externalscan.ErrInvalidSplit)
	}
	switch d.Decision {
	case DecisionSelected, DecisionPruned, DecisionRetainedUncertain:
	default:
		return fmt.Errorf("%w: unknown pruning decision %q", externalscan.ErrInvalidSplit, d.Decision)
	}
	switch d.MetadataSource {
	case MetadataPartition, MetadataMinMax, MetadataRowGroup, MetadataDictionary, MetadataBloom, MetadataPageIndex:
	default:
		return fmt.Errorf("%w: unknown pruning metadata source %q", externalscan.ErrInvalidSplit, d.MetadataSource)
	}
	if err := d.SourceIdentity.Validate(); err != nil {
		return err
	}
	if d.SnapshotID == "" || d.SchemaFingerprint == "" {
		return fmt.Errorf("%w: pruning decision is not pinned to Snapshot/schema", externalscan.ErrInvalidSplit)
	}
	return nil
}

// Redacted returns diagnostics-safe fields only; it never includes a source
// path, SQL text, endpoint, credential, or provider payload.
func (d PruningDecision) Redacted() map[string]any {
	return map[string]any{
		"unit_id":               d.UnitID,
		"decision":              d.Decision,
		"metadata_source":       d.MetadataSource,
		"predicate_fingerprint": d.PredicateFingerprint,
		"reason":                d.Reason,
		"catalog_uuid":          d.SourceIdentity.CatalogUUID,
		"namespace":             append([]string(nil), d.SourceIdentity.Namespace...),
		"table":                 d.SourceIdentity.Table,
		"snapshot_id":           d.SnapshotID,
		"schema_fingerprint":    d.SchemaFingerprint,
	}
}

// PruneTasks removes manifest/file tasks that cannot contribute to a query.
// The predicate is evaluated from Iceberg partition/file metadata before any
// Parquet object is opened; residual SQL predicates remain TiDB's work.
func PruneTasks(tasks []ScanTask, keep func(ScanTask) bool) []ScanTask {
	if keep == nil {
		return append([]ScanTask(nil), tasks...)
	}
	pruned := make([]ScanTask, 0, len(tasks))
	for _, task := range tasks {
		if keep(task) {
			pruned = append(pruned, task)
		}
	}
	return pruned
}
