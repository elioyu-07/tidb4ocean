# Apache Iceberg manifest-list and manifest Avro schemas

This note summarizes the schemas and decoding rules needed to inspect Iceberg
manifest-list and manifest files (format versions 1, 2 and 3).  The normative
specification is the Apache Iceberg table format spec:

* [Manifest lists](https://iceberg.apache.org/spec/#manifest-lists)
* [Manifests](https://iceberg.apache.org/spec/#manifests)
* [Data files](https://iceberg.apache.org/spec/#data-files)
* [Avro object container file](https://avro.apache.org/docs/current/specification/#object-container-files)

The Apache implementation that constructs the schemas is in
[`ManifestLists.java`](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/ManifestLists.java)
and [`ManifestSchemas.java`](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/ManifestSchemas.java);
the manifest reader/writer code is in
[`ManifestReader.java`](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/ManifestReader.java)
and [`ManifestWriter.java`](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/ManifestWriter.java).

## Common encoding: Avro Object Container File (OCF)

Both manifest lists and manifests are Avro OCF files, not a bare Avro datum.
An OCF starts with magic bytes `Obj\x01`, followed by a metadata map and a
16-byte sync marker, then one or more blocks (`object_count`, `block_size`,
block data, sync marker).  The metadata map contains at least `avro.schema`
(the JSON writer schema); `avro.codec` identifies compression (`null` when
uncompressed, or a codec such as `deflate`/`snappy`). Iceberg writers also add
format metadata: manifest lists include `snapshot-id`, `parent-snapshot-id`,
`format-version` (and `sequence-number` for v2+); manifest files include
`schema`, `partition-spec`, `partition-spec-id`, and `format-version`. Use an
Avro OCF reader (which handles block compression, schema resolution and sync
markers) rather than trying to parse the payload as JSON or line-delimited
records.

## Manifest-list schema

A manifest list is written for each snapshot and contains one record per
manifest file.  Field IDs below are Iceberg IDs (the Avro field names are the
same):

| ID | Field | Type / requirement | Meaning |
|---:|---|---|---|
| 500 | `manifest_path` | string, required | URI/path of the manifest Avro file. |
| 501 | `manifest_length` | long, required | Manifest file length in bytes. |
| 502 | `partition_spec_id` | int, required | Partition spec used by entries in that manifest. |
| 517 | `content` | int, required (v2+) | `0` = data manifests, `1` = delete manifests. Defaults to `0` when reading older writers. |
| 515 | `sequence_number` | long, required (v2+) | Sequence number assigned to the manifest. |
| 516 | `min_sequence_number` | long, required (v2+) | Minimum sequence number of entries in the manifest. |
| 503 | `added_snapshot_id` | long, required | Snapshot that added this manifest. |
| 504/505/506 | `added_files_count`, `existing_files_count`, `deleted_files_count` | int (required in v2+, optional in v1) | Number of entries by status. |
| 512/513/514 | `added_rows_count`, `existing_rows_count`, `deleted_rows_count` | long (required in v2+, optional in v1) | Row totals by status. |
| 507 | `partitions` | array of partition-field-summary records, optional | Per partition field null/NaN and lower/upper bound summaries. |
| 519 | `key_metadata` | bytes, optional | Encryption key metadata. |
| 520 | `first_row_id` | long, optional (format v3) | First `_row_id` assigned to rows in this manifest. |

A partition-field-summary record has `contains_null` (boolean, required),
`contains_nan` (boolean, optional), `lower_bound` (bytes, optional), and
`upper_bound` (bytes, optional). Bounds are Iceberg type encodings, not UTF-8
strings in general.

## Manifest (entry) schema

A manifest OCF stores one record per data/delete file entry:

* `status` (int, required): `0` existing, `1` added, `2` deleted.
* `snapshot_id` (long; required in v1, optional in v2+).
* `sequence_number` and `file_sequence_number` (long, optional; v2+).
* `data_file` (required nested record; schema depends on table format version and
  the manifest's partition spec).

The `data_file` record fields are:

| ID | Field | Type / requirement | Notes |
|---:|---|---|---|
| 134 | `content` | int, required (v2+) | `0` data, `1` position deletes, `2` equality deletes. |
| 100 | `file_path` | **string, required** | Fully qualified URI (with filesystem scheme) of the data/delete file. |
| 101 | `file_format` | string, required | `AVRO`, `ORC`, `PARQUET` (and newer formats such as `PUFFIN`). |
| 102 | `partition` | required struct | Tuple whose fields come from the manifest's partition spec. |
| 103 | `record_count` | long, required | Number of records/rows represented by the file. |
| 104 | `file_size_in_bytes` | long, required | File size. |
| 105 | `block_size_in_bytes` | long, v1 only (deprecated) | Legacy field; v2 writers omit it. |
| 108-110 | `column_sizes`, `value_counts`, `null_value_counts` | map<int,long>, optional | Column metrics keyed by Iceberg field ID. |
| 137 | `nan_value_counts` | map<int,long>, optional | NaN counts (v2+). |
| 125/128 | `lower_bounds`, `upper_bounds` | map<int,bytes>, optional | Column bounds keyed by field ID. |
| 131 | `key_metadata` | bytes, optional | Encryption metadata. |
| 132 | `split_offsets` | array<long>, optional | Splittable offsets (typically Parquet). |
| 135 | `equality_ids` | array<int>, optional (delete files) | Field IDs participating in equality deletes. |
| 140 | `sort_order_id` | int, optional | Sort order ID used to write the file. |
| 142 | `first_row_id` | long, optional (v3) | `_row_id` of the first row. |
| 143 | `referenced_data_file` | string, optional | URI of referenced data file for position deletes. |
| 144/145 | `content_offset`, `content_size_in_bytes` | long, optional (v3) | Byte range of referenced content. |

## Extracting `data_file.file_path`

1. Open the manifest-list URI as an Avro OCF and iterate records.  Read each
   record's `manifest_path` (and `content` if filtering data vs deletes).
2. For each `manifest_path`, open that URI as another Avro OCF.  Iterate manifest
   entry records; skip entries whose `status` is `DELETED` if only live files are
   needed (snapshot semantics may require retaining all statuses).
3. Access the nested `data_file` record and then its required `file_path` string.
   In generic Avro APIs this is equivalent to
   `entry["data_file"]["file_path"]`; no partition-spec lookup is needed for
   this field.  The field is always present for valid manifests, including
   delete-file entries.  Keep the URI exactly as encoded (do not URL-decode or
   normalize it unless the caller explicitly requests that).
4. Respect the table/manifest format version when resolving schemas.  In
   particular, v1 lacks `content`, sequence fields, NaN metrics and several v3
   row-ID/content-range fields; Avro schema resolution should supply defaults or
   nulls for fields absent in older files.

Because manifests may be compressed and contain multiple Avro blocks, random
byte scanning for the string `file_path` is not valid; use a conforming OCF
reader and Avro schema resolution.