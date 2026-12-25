// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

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

// PruneOutcome is the connector-neutral result of evaluating one metadata
// proof. Uncertain metadata retains the unit and never silently excludes it.
type PruneOutcome int

const (
	PruneSelected PruneOutcome = iota
	PruneExcluded
	PruneUncertain
)

// PartitionPredicate is a connector-validated predicate over an Iceberg
// partition transform or file-statistics column. Missing metadata is never a
// proof of exclusion and is returned as PruneUncertain.
type PartitionPredicate struct {
	Column    string
	Operation string
	Value     any
}

// EvaluateTaskPruning applies partition values and lower/upper file bounds to
// each data file. It returns one redacted decision per file and preserves all
// uncertain units for residual evaluation.
func EvaluateTaskPruning(tasks []ScanTask, predicates []PartitionPredicate, identity externalscan.SourceIdentity, snapshotID, schemaFingerprint string) ([]ScanTask, []PruningDecision, error) {
	if len(predicates) == 0 {
		return append([]ScanTask(nil), tasks...), nil, nil
	}
	predicateFingerprint := fingerprintPartitionPredicates(predicates)
	return EvaluatePruning(tasks, func(task ScanTask) (PruneOutcome, MetadataSource, string) {
		uncertainSource := MetadataPartition
		uncertainReason := "metadata is uncertain"
		for _, predicate := range predicates {
			outcome, source, reason := evaluatePartitionPredicate(task, predicate)
			if outcome == PruneExcluded {
				return outcome, source, reason
			}
			if outcome == PruneUncertain {
				uncertainSource, uncertainReason = source, reason
			}
		}
		if uncertainReason != "metadata is uncertain" {
			return PruneUncertain, uncertainSource, uncertainReason
		}
		return PruneSelected, MetadataPartition, "partition/file metadata may match"
	}, identity, snapshotID, schemaFingerprint, predicateFingerprint)
}

func evaluatePartitionPredicate(task ScanTask, predicate PartitionPredicate) (PruneOutcome, MetadataSource, string) {
	if predicate.Column == "" {
		return PruneUncertain, MetadataPartition, "partition column is missing"
	}
	value, hasPartition := task.PartitionValues[predicate.Column]
	lower, hasLower := task.LowerBounds[predicate.Column]
	upper, hasUpper := task.UpperBounds[predicate.Column]
	if hasPartition {
		if !partitionValueMayMatch(value, predicate.Operation, predicate.Value) {
			return PruneExcluded, MetadataPartition, "partition transform excludes predicate"
		}
		return PruneSelected, MetadataPartition, "partition transform may match"
	}
	if !hasLower || !hasUpper {
		return PruneUncertain, MetadataMinMax, "partition and file bounds are unavailable"
	}
	if !fileBoundsMayMatch(lower, upper, predicate.Operation, predicate.Value) {
		return PruneExcluded, MetadataMinMax, "file statistics exclude predicate"
	}
	return PruneSelected, MetadataMinMax, "file statistics may match"
}

func partitionValueMayMatch(value any, operation string, target any) bool {
	cmp := comparePartitionValues(value, target)
	if cmp == 2 {
		return true
	}
	switch strings.ToLower(operation) {
	case "equal", "=":
		return cmp == 0
	case "not_equal", "<>", "!=":
		return cmp != 0
	case "less", "<":
		return cmp < 0
	case "less_equal", "<=":
		return cmp <= 0
	case "greater", ">":
		return cmp > 0
	case "greater_equal", ">=":
		return cmp >= 0
	case "is_null":
		return value == nil
	case "is_not_null":
		return value != nil
	default:
		return true
	}
}

func fileBoundsMayMatch(lower, upper any, operation string, target any) bool {
	lowerCmp := comparePartitionValues(target, lower)
	upperCmp := comparePartitionValues(target, upper)
	if lowerCmp == 2 || upperCmp == 2 {
		return true
	}
	switch strings.ToLower(operation) {
	case "equal", "=":
		return lowerCmp >= 0 && upperCmp <= 0
	case "less", "<":
		return comparePartitionValues(lower, target) < 0
	case "less_equal", "<=":
		return comparePartitionValues(lower, target) <= 0
	case "greater", ">":
		return comparePartitionValues(upper, target) > 0
	case "greater_equal", ">=":
		return comparePartitionValues(upper, target) >= 0
	default:
		return true
	}
}

func comparePartitionValues(left, right any) int {
	if left == nil || right == nil {
		return 2
	}
	if l, ok := numericPartitionValue(left); ok {
		if r, ok := numericPartitionValue(right); ok {
			switch {
			case l < r:
				return -1
			case l > r:
				return 1
			default:
				return 0
			}
		}
	}
	ls, lok := left.(string)
	rs, rok := right.(string)
	if lok && rok {
		switch {
		case ls < rs:
			return -1
		case ls > rs:
			return 1
		default:
			return 0
		}
	}
	return 2
}

func numericPartitionValue(value any) (float64, bool) {
	switch value := value.(type) {
	case int:
		return float64(value), true
	case int8:
		return float64(value), true
	case int16:
		return float64(value), true
	case int32:
		return float64(value), true
	case int64:
		return float64(value), true
	case uint:
		return float64(value), true
	case uint8:
		return float64(value), true
	case uint16:
		return float64(value), true
	case uint32:
		return float64(value), true
	case uint64:
		return float64(value), true
	case float32:
		return float64(value), true
	case float64:
		return value, true
	default:
		return 0, false
	}
}

func fingerprintPartitionPredicates(predicates []PartitionPredicate) string {
	canonical := make([]string, 0, len(predicates))
	for _, predicate := range predicates {
		canonical = append(canonical, predicate.Column+":"+strings.ToLower(predicate.Operation)+":"+fmt.Sprint(predicate.Value))
	}
	sort.Strings(canonical)
	digest := sha256.Sum256([]byte(strings.Join(canonical, "|")))
	return hex.EncodeToString(digest[:])
}

// EvaluatePruning applies a proof callback to each data file and emits a
// redacted decision for every unit. It is intentionally independent of SQL
// expression parsing so providers can add validated partition/statistics
// adapters without changing TiDB Core.
func EvaluatePruning(tasks []ScanTask, decide func(ScanTask) (PruneOutcome, MetadataSource, string), identity externalscan.SourceIdentity, snapshotID, schemaFingerprint, predicateFingerprint string) ([]ScanTask, []PruningDecision, error) {
	if decide == nil {
		return append([]ScanTask(nil), tasks...), nil, nil
	}
	selectedTasks := make([]ScanTask, 0, len(tasks))
	decisions := make([]PruningDecision, 0)
	for _, task := range tasks {
		selectedFiles := make([]string, 0, len(task.DataFiles))
		for _, file := range task.DataFiles {
			unit := task
			unit.DataFiles = []string{file}
			outcome, source, reason := decide(unit)
			decision := DecisionSelected
			switch outcome {
			case PruneExcluded:
				decision = DecisionPruned
			case PruneUncertain:
				decision = DecisionRetainedUncertain
			}
			pruning := PruningDecision{
				UnitID:               file,
				Decision:             decision,
				MetadataSource:       source,
				PredicateFingerprint: predicateFingerprint,
				Reason:               reason,
				SourceIdentity:       identity,
				SnapshotID:           snapshotID,
				SchemaFingerprint:    schemaFingerprint,
			}
			if err := pruning.Validate(); err != nil {
				return nil, nil, err
			}
			decisions = append(decisions, pruning)
			if outcome != PruneExcluded {
				selectedFiles = append(selectedFiles, file)
			}
		}
		if len(selectedFiles) > 0 {
			task.DataFiles = selectedFiles
			selectedTasks = append(selectedTasks, task)
		}
	}
	return selectedTasks, decisions, nil
}
