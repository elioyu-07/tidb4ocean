// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"

	"github.com/hamba/avro/v2/ocf"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
)

// AvroManifestLoader is the production ManifestLoader for Iceberg OCF files.
// It keeps Avro decoding and URI-to-object-key translation behind the existing
// ManifestLoader seam used by Provider.
type AvroManifestLoader struct {
	Store externalparquet.ObjectStore
}

func (l AvroManifestLoader) Plan(ctx context.Context, snapshotID int64, manifestList string) ([]ScanTask, error) {
	return l.plan(ctx, snapshotID, manifestList, manifestFieldResolver{})
}

// PlanWithMetadata resolves Iceberg's field-ID keyed partition and file-bound
// maps against the pinned table schema before pruning.  The original Plan
// method remains metadata-agnostic for callers that only need file discovery;
// production Provider paths use this method so schema renames never turn
// numeric manifest keys into silently unmatchable column names.
func (l AvroManifestLoader) PlanWithMetadata(ctx context.Context, snapshotID int64, manifestList string, tableMetadata TableMetadata) ([]ScanTask, error) {
	fieldNames, err := manifestFieldResolverFor(tableMetadata)
	if err != nil {
		return nil, err
	}
	return l.plan(ctx, snapshotID, manifestList, fieldNames)
}

func (l AvroManifestLoader) plan(ctx context.Context, snapshotID int64, manifestList string, fieldNames manifestFieldResolver) ([]ScanTask, error) {
	if l.Store == nil {
		return nil, errors.New("Iceberg Avro manifest loader requires an object store")
	}
	listData, err := readManifestObject(ctx, l.Store, manifestList)
	if err != nil {
		return nil, err
	}
	listRecords, err := decodeManifestOCF(listData)
	if err != nil {
		return nil, fmt.Errorf("decode Iceberg manifest list: %w", err)
	}
	tasks := make([]ScanTask, 0, len(listRecords))
	seenFiles := make(map[string]struct{})
	deleteFilesPresent := false
	for _, listRecord := range listRecords {
		content, err := optionalInt(listRecord["content"])
		if err != nil {
			return nil, fmt.Errorf("manifest-list content: %w", err)
		}
		if content < 0 || content > 2 {
			return nil, fmt.Errorf("%w: content %d", ErrUnsupportedManifestContent, content)
		}
		if content != 0 { // v2+ delete manifests are not executable in this feature.
			deleteFilesPresent = true
			continue
		}
		manifestPath, ok := listRecord["manifest_path"].(string)
		if !ok || manifestPath == "" {
			return nil, errors.New("manifest-list record has no manifest_path")
		}
		manifestData, err := readManifestObject(ctx, l.Store, manifestPath)
		if err != nil {
			return nil, err
		}
		manifestRecords, err := decodeManifestOCF(manifestData)
		if err != nil {
			return nil, fmt.Errorf("decode Iceberg manifest %s: %w", manifestPath, err)
		}
		for _, entry := range manifestRecords {
			status, err := optionalInt(entry["status"])
			if err != nil {
				return nil, fmt.Errorf("manifest %s status: %w", manifestPath, err)
			}
			if status == 2 { // DELETED entries are not live scan files.
				continue
			}
			dataFile, ok := entry["data_file"].(map[string]any)
			if !ok {
				return nil, fmt.Errorf("manifest %s has no data_file", manifestPath)
			}
			filePath, ok := dataFile["file_path"].(string)
			if !ok || filePath == "" {
				return nil, fmt.Errorf("manifest %s has no data_file.file_path", manifestPath)
			}
			if _, exists := seenFiles[filePath]; exists {
				return nil, fmt.Errorf("%w: %s", ErrDuplicateDataFile, filePath)
			}
			seenFiles[filePath] = struct{}{}
			recordCount, recordCountKnown, err := optionalRecordCount(dataFile["record_count"])
			if err != nil {
				return nil, fmt.Errorf("manifest %s record_count: %w", manifestPath, err)
			}
			partitionValues := make(map[string]any)
			lowerBounds := make(map[string]any)
			upperBounds := make(map[string]any)
			// Iceberg manifests encode partition and bounds by field ID. The
			// planner may provide a name-resolved adapter; for generic Avro
			// manifests we preserve string keys and never infer unsafe names.
			mergeMetadataMap(partitionValues, dataFile["partition"], fieldNames.partition)
			mergeMetadataMap(lowerBounds, dataFile["lower_bounds"], fieldNames.data)
			mergeMetadataMap(upperBounds, dataFile["upper_bounds"], fieldNames.data)
			if len(partitionValues) == 0 {
				partitionValues = nil
			}
			if len(lowerBounds) == 0 {
				lowerBounds = nil
			}
			if len(upperBounds) == 0 {
				upperBounds = nil
			}
			fileSize, fileSizeKnown, err := optionalRecordCount(dataFile["file_size_in_bytes"])
			if err != nil {
				return nil, fmt.Errorf("manifest %s file_size_in_bytes: %w", manifestPath, err)
			}
			metrics := IcebergDataFileMetrics{RecordCount: recordCount, RecordCountKnown: recordCountKnown,
				FileSizeBytes: int64(fileSize), FileSizeKnown: fileSizeKnown,
				ValueCounts:     numericMetricMap(dataFile["value_counts"]),
				NullValueCounts: numericMetricMap(dataFile["null_value_counts"]),
				NaNValueCounts:  numericMetricMap(dataFile["nan_value_counts"]),
				LowerBounds:     lowerBounds, UpperBounds: upperBounds, Provenance: "manifest"}
			if err := metrics.Validate(); err != nil {
				return nil, fmt.Errorf("manifest %s metrics: %w", manifestPath, err)
			}
			partitionSpecID, _ := optionalInt(firstValue(listRecord, "partition_spec_id", "partition-spec-id"))
			tasks = append(tasks, ScanTask{SnapshotID: strconv.FormatInt(snapshotID, 10), Manifest: manifestPath, DataFiles: []string{filePath},
				PartitionSpecID: partitionSpecID, Content: content,
				RecordCount: recordCount, RecordCountKnown: recordCountKnown,
				PartitionValues: partitionValues, LowerBounds: lowerBounds, UpperBounds: upperBounds, Metrics: metrics})
		}
	}
	if deleteFilesPresent {
		return nil, fmt.Errorf("%w: snapshot %d", ErrDeleteSemanticsUnsupported, snapshotID)
	}
	return tasks, nil
}

func optionalRecordCount(value any) (int64, bool, error) {
	if value == nil {
		return 0, false, nil
	}
	count, err := optionalInt(value)
	if err != nil {
		return 0, false, err
	}
	if count < 0 {
		return 0, false, fmt.Errorf("negative record count %d", count)
	}
	return int64(count), true, nil
}

func mergeMetadataMap(target map[string]any, value any, fieldNames map[int]string) {
	values := make(map[string]any)
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			values[key] = item
		}
	case map[int]any:
		for key, item := range typed {
			values[strconv.Itoa(key)] = item
		}
	case map[int32]any:
		for key, item := range typed {
			values[strconv.FormatInt(int64(key), 10)] = item
		}
	case map[int64]any:
		for key, item := range typed {
			values[strconv.FormatInt(key, 10)] = item
		}
	default:
		return
	}
	for key, item := range values {
		if !metadataScalar(item) {
			continue
		}
		if fieldNames != nil {
			if fieldID, err := strconv.Atoi(key); err == nil {
				if name := fieldNames[fieldID]; name != "" {
					key = name
				}
			}
		}
		target[key] = item
	}
}

type manifestFieldResolver struct {
	partition map[int]string
	data      map[int]string
}

// manifestFieldResolverFor returns separate schema-name lookups for data-field
// IDs (lower/upper bounds) and partition-field IDs (partition values). Iceberg
// keeps these maps keyed by independent ID spaces, so combining them could
// mis-map a valid partition field when its ID happens to equal a data field ID.
func manifestFieldResolverFor(metadata TableMetadata) (manifestFieldResolver, error) {
	schema, err := metadata.CurrentSchema()
	if err != nil {
		return manifestFieldResolver{}, err
	}
	data := make(map[int]string, len(schema.Fields))
	for _, field := range schema.Fields {
		data[field.ID] = field.Name
	}
	partition := make(map[int]string, 8)
	for _, spec := range metadata.PartitionSpecs {
		for _, field := range spec.Fields {
			if strings.TrimSpace(field.Name) == "" {
				return manifestFieldResolver{}, fmt.Errorf("%w: partition field %d has no name", ErrInvalidMetadata, field.FieldID)
			}
			partition[field.FieldID] = field.Name
		}
	}
	return manifestFieldResolver{partition: partition, data: data}, nil
}

func numericMetricMap(value any) map[string]int64 {
	result := make(map[string]int64)
	values := make(map[string]any)
	switch typed := value.(type) {
	case map[string]any:
		values = typed
	case map[int]any:
		for key, item := range typed {
			values[strconv.Itoa(key)] = item
		}
	case map[int64]any:
		for key, item := range typed {
			values[strconv.FormatInt(key, 10)] = item
		}
	}
	for key, item := range values {
		if count, err := optionalInt(item); err == nil && count >= 0 {
			result[key] = int64(count)
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func firstValue(record map[string]any, keys ...string) any {
	for _, key := range keys {
		if value, ok := record[key]; ok {
			return value
		}
	}
	return nil
}

func metadataScalar(value any) bool {
	switch value.(type) {
	case nil, bool, string, []byte, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return true
	default:
		return false
	}
}

func decodeManifestOCF(data []byte) ([]map[string]any, error) {
	decoder, err := ocf.NewDecoder(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	var records []map[string]any
	for decoder.HasNext() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	if err := decoder.Error(); err != nil {
		return nil, err
	}
	return records, nil
}

func optionalInt(value any) (int, error) {
	switch value := value.(type) {
	case nil:
		return 0, nil
	case int:
		return value, nil
	case int32:
		return int(value), nil
	case int64:
		return int(value), nil
	case float64:
		return int(value), nil
	default:
		return 0, fmt.Errorf("expected integer, got %T", value)
	}
}

func readManifestObject(ctx context.Context, store externalparquet.ObjectStore, path string) ([]byte, error) {
	key := manifestObjectKey(path)
	size, err := store.Size(ctx, key)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("invalid object size %d for %s", size, path)
	}
	data, err := store.ReadRange(ctx, key, 0, size)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != size {
		return nil, io.ErrUnexpectedEOF
	}
	return data, nil
}

func manifestObjectKey(path string) string {
	parsed, err := url.Parse(path)
	if err != nil || parsed.Scheme == "" {
		return path
	}
	return strings.TrimPrefix(parsed.Path, "/")
}
