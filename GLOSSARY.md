# Domain Glossary

## External Source

A data system outside TiDB's native transactional storage that exposes table data for querying.

## Native Table

A table stored in TiDB's native transactional storage and governed by TiDB's existing transaction and consistency behavior.

## External Table

A named SQL object that represents an External Source table and can be queried with the same SQL surface used for Native Tables.

## Lake Query

A query that reads data from one or more External Sources.

## Hybrid Query

A SQL query that combines data from an External Source with one or more Native Tables.

## Catalog

The authority that identifies external tables and resolves their schema, table history, and current snapshot.

## Connector

The integration that makes one External Source available through the common External Source model.

## Table Format

The table-level contract that defines logical tables, metadata, snapshots, and table history. Iceberg and Hudi are table formats.

## File Format

The physical encoding used to store table records. Parquet is a file format.

## Pushdown

The execution of a query operation as close as possible to the data source so less data crosses the source boundary.

## Partition Pruning

The elimination of external table partitions that cannot contribute rows to a query.

## Snapshot

A consistent view of a table's data at a point in that table's history.

## Credential Profile

A server-side named reference to the credentials used to access an External Source. SQL refers to the name, never to the secret value.

## Control Plane

The part of the product that manages External Source registration, Catalog metadata, credentials, access policy, and health state.

## Data Plane

The part of the product that plans and executes Lake Queries, including external scans, pushdown, batching, and resource controls.

## Lake Capability

The optional product capability that enables Lake Queries and Hybrid Queries. When disabled, Native Tables retain their existing behavior.
