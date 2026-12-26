// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestMockProviderBatchReaderLifecycle(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	const tableID = int64(42)
	external.RegisterProvider(tableID, external.MockProvider{
		Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(7)}}}},
	})
	t.Cleanup(func() { external.UnregisterProvider(tableID) })

	reader, err := external.NewReader(context.Background(), &model.TableInfo{ID: tableID})
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.Equal(t, int64(7), batch.Rows[0][0].GetInt64())
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, reader.Close())
}

func TestNewReaderRequiresCapabilityAndProvider(t *testing.T) {
	const tableID = int64(43)
	external.SetLakeCapabilityEnabled(false)
	_, err := external.NewReader(context.Background(), &model.TableInfo{ID: tableID})
	require.ErrorIs(t, err, external.ErrCapabilityDisabled)

	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	_, err = external.NewReader(context.Background(), &model.TableInfo{ID: tableID})
	require.Error(t, err)
	require.True(t, errors.Is(err, external.ErrProviderNotRegistered))
}

func TestScanMetricsCopiesFallbackCounters(t *testing.T) {
	const tableID = int64(4242)
	metrics := external.ScanMetrics{Fallbacks: map[string]int64{"metadata_corrupt": 1}}
	external.SetScanMetrics(tableID, metrics)
	t.Cleanup(func() { external.ResetScanMetrics(tableID) })
	metrics.Fallbacks["metadata_corrupt"] = 99
	got, ok := external.LastScanMetrics(tableID)
	require.True(t, ok)
	require.Equal(t, int64(1), got.Fallbacks["metadata_corrupt"])
	got.Fallbacks["metadata_corrupt"] = 77
	again, ok := external.LastScanMetrics(tableID)
	require.True(t, ok)
	require.Equal(t, int64(1), again.Fallbacks["metadata_corrupt"])
}

func TestNewReaderFallsBackToServerConnectorFactory(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	const tableID = int64(44)
	external.RegisterConnector("MOCK", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(9)}}}}}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("mock") })
	reader, err := external.NewReader(context.Background(), &model.TableInfo{ID: tableID, ExternalConnector: "mock"})
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(9), batch.Rows[0][0].GetInt64())
	require.NoError(t, reader.Close())
}

type metadataCountProvider struct{}

func (metadataCountProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return nil, errors.New("metadata count provider should use pushdown")
}

func (metadataCountProvider) Capabilities(context.Context, external.ExternalObjectContext) (external.CapabilitySet, error) {
	return external.CapabilitySet{Bits: external.CapabilityRowCount}, nil
}

func (metadataCountProvider) RowCount(context.Context, external.ExternalObjectContext) (int64, bool, error) {
	return 42, true, nil
}

func TestNewReaderWithPushdownUsesMetadataRowCount(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("metadata-count", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return metadataCountProvider{}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("metadata-count") })
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "metadata-count",
	})
	require.NoError(t, err)
	snapshot := external.PinnedSnapshotContextForObject(objectContext)
	reader, negotiated, err := external.NewReaderWithPushdown(context.Background(), &model.TableInfo{ExternalConnector: "metadata-count"}, objectContext, external.PushdownRequest{
		RowCount: true, SnapshotContext: &snapshot,
	})
	require.NoError(t, err)
	require.True(t, negotiated.RowCountAccepted)
	metadataReader, ok := reader.(external.MetadataRowCountReader)
	require.True(t, ok)
	count, exact := metadataReader.MetadataRowCount()
	require.True(t, exact)
	require.Equal(t, int64(42), count)
}

func TestValidateRegistrationResolvesNamedProfiles(t *testing.T) {
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{
		Name: "catalog-test", Endpoint: "https://catalog.invalid", Warehouse: "warehouse",
	}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{
		Name: "credential-test", Secret: "do-not-log",
	}))
	require.NoError(t, external.ValidateRegistration(
		"iceberg", "catalog-test", "analytics", "orders", "credential-test",
	))
	require.ErrorIs(t,
		external.ValidateRegistration("iceberg", "missing", "analytics", "orders", "credential-test"),
		external.ErrCatalogProfileNotFound,
	)
}

func TestResolveSchemaThroughIdentityProvider(t *testing.T) {
	identity := external.ExternalIdentity{
		Connector: "mock", CatalogProfile: "catalog-test", Namespace: "analytics",
		Table: "orders", CredentialProfile: "credential-test",
	}
	external.RegisterIdentityProvider(identity, external.MockProvider{SchemaColumns: []*model.ColumnInfo{{
		Name: pmodel.NewCIStr("id"), Offset: 0, State: model.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeLonglong),
	}}})
	columns, err := external.ResolveSchema(context.Background(), identity)
	require.NoError(t, err)
	require.Len(t, columns, 1)
	require.Equal(t, "id", columns[0].Name.O)
}

func TestConnectorExplainDisplayName(t *testing.T) {
	external.RegisterConnectorDisplayName("ICEBERG-REST", "Iceberg")
	t.Cleanup(func() { external.UnregisterConnectorDisplayName("iceberg-rest") })

	require.Equal(t, "Iceberg", external.ExplainSourceName("iceberg-rest"))
	require.Equal(t, "IcebergTableFullScan", external.ExplainExternalTableFullScanName("iceberg-rest"))
	require.Equal(t, "External", external.ExplainSourceName("unknown-provider"))
	require.Equal(t, "ExternalTableFullScan", external.ExplainExternalTableFullScanName("unknown-provider"))
}

type parallelTestProvider struct{}

func (parallelTestProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return nil, errors.New("legacy reader should not be selected")
}

func (parallelTestProvider) PlanParallelScan(context.Context, external.ExternalObjectContext) (scan.PinnedSnapshotContext, []scan.ScanSplit, scan.SplitReaderFactory, error) {
	split := scan.ScanSplit{ContractVersion: scan.CurrentContractVersion, SplitID: "split-1",
		SourceIdentity:  scan.SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "events"},
		VirtualObjectID: 7, SchemaFingerprint: "schema-1", SnapshotID: "101", ManifestList: "manifest-101",
		Range: scan.FileRange{Path: "file.parquet"}, AuthorizationRef: "cred-lake", ResultOwner: "split-1"}
	return scan.PinnedSnapshotContext{SourceIdentity: split.SourceIdentity, VirtualObjectID: 7, SchemaFingerprint: "schema-1", SnapshotID: "101", ManifestList: "manifest-101"}, []scan.ScanSplit{split}, parallelTestFactory{}, nil
}

type parallelTestFactory struct{}

func (parallelTestFactory) NewSplitReader(context.Context, scan.ScanSplit) (scan.SplitReader, error) {
	return &parallelTestReader{}, nil
}

type parallelTestReader struct{ done bool }

func (r *parallelTestReader) Open(context.Context, scan.ScanSplit) error { return nil }
func (r *parallelTestReader) Next(context.Context) (scan.ExternalBatch, error) {
	if r.done {
		return scan.ExternalBatch{}, io.EOF
	}
	r.done = true
	return scan.ExternalBatch{SplitID: "split-1", SnapshotID: "101", Rows: [][]types.Datum{{types.NewIntDatum(11)}}}, nil
}
func (r *parallelTestReader) Close() error { return nil }

func TestParallelReaderUsesSplitProviderAndReturnsBatches(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	const tableID = int64(45)
	external.RegisterProvider(tableID, parallelTestProvider{})
	t.Cleanup(func() { external.UnregisterProvider(tableID) })
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "events")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "test", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	reader, err := external.NewParallelReaderWithObjectContext(context.Background(), &model.TableInfo{ID: tableID, ExternalConnector: "test"}, objectContext, 1, nil)
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(11), batch.Rows[0][0].GetInt64())
	_, err = reader.Next(context.Background())
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, reader.Close())
	diagnosticProvider, ok := reader.(external.ScanDiagnosticProvider)
	require.True(t, ok)
	diagnostic := diagnosticProvider.ScanDiagnostic()
	require.Equal(t, "101", diagnostic.SnapshotID)
	require.Equal(t, int64(1), diagnostic.SplitCount)
	require.False(t, diagnostic.ClaimsParallel())
	metricsProvider, ok := reader.(external.ScanMetricsProvider)
	require.True(t, ok)
	metrics := metricsProvider.ScanMetrics()
	require.Equal(t, int64(1), metrics.SelectedFiles)
	require.Equal(t, int64(1), metrics.ReadFiles)
	require.Equal(t, int64(1), metrics.Rows)
}

func TestParallelReaderPrefersTerminalEOFOverReleasedContext(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	const tableID = int64(46)
	external.RegisterProvider(tableID, parallelTestProvider{})
	t.Cleanup(func() { external.UnregisterProvider(tableID) })
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "events")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: "analytics", SchemaID: 1, SchemaFingerprint: "schema-1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "test", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	reader, err := external.NewParallelReaderWithObjectContext(context.Background(), &model.TableInfo{ID: tableID, ExternalConnector: "test"}, objectContext, 1, nil)
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	_, err = reader.Next(context.Background())
	require.NoError(t, err)
	time.Sleep(10 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = reader.Next(ctx)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, reader.Close())
}

func TestColumnarBatchMaterializesOnceAndReleases(t *testing.T) {
	batch := external.ExternalBatch{Columnar: &external.ColumnarBatch{
		RowCount: 2,
		Columns:  [][]types.Datum{{types.NewIntDatum(1), types.NewIntDatum(2)}, {types.NewStringDatum("a"), types.NewStringDatum("b")}},
	}}
	rows, err := batch.MaterializeRows()
	require.NoError(t, err)
	require.Equal(t, int64(1), rows[0][0].GetInt64())
	require.Equal(t, "b", rows[1][1].GetString())
	again, err := batch.MaterializeRows()
	require.NoError(t, err)
	require.Same(t, &rows[0][0], &again[0][0])
	batch.Release()
	_, err = batch.MaterializeRows()
	require.Error(t, err)
}

func TestParallelReaderCloseAfterEarlyConsumerStopIsNotAnError(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	const tableID = int64(47)
	external.RegisterProvider(tableID, earlyCloseParallelProvider{})
	t.Cleanup(func() { external.UnregisterProvider(tableID) })
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "events")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "test", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	reader, err := external.NewParallelReaderWithObjectContext(context.Background(), &model.TableInfo{ID: tableID, ExternalConnector: "test"}, objectContext, 2, nil)
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	_, err = reader.Next(context.Background())
	require.NoError(t, err)
	// LIMIT and other upper operators are allowed to stop before the controller
	// reaches EOF; that expected cancellation must not turn Close into a query error.
	require.NoError(t, reader.Close())
}

type earlyCloseParallelProvider struct{}

func (earlyCloseParallelProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return nil, errors.New("legacy reader should not be selected")
}

func (earlyCloseParallelProvider) PlanParallelScan(context.Context, external.ExternalObjectContext) (scan.PinnedSnapshotContext, []scan.ScanSplit, scan.SplitReaderFactory, error) {
	identity := scan.SourceIdentity{CatalogUUID: "catalog-1", Namespace: []string{"analytics"}, Table: "events"}
	splits := []scan.ScanSplit{
		{ContractVersion: scan.CurrentContractVersion, SplitID: "split-a", SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-1", SnapshotID: "101", ManifestList: "manifest-101", Range: scan.FileRange{Path: "a.parquet"}, AuthorizationRef: "cred-lake", ResultOwner: "split-a"},
		{ContractVersion: scan.CurrentContractVersion, SplitID: "split-b", SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-1", SnapshotID: "101", ManifestList: "manifest-101", Range: scan.FileRange{Path: "b.parquet"}, AuthorizationRef: "cred-lake", ResultOwner: "split-b"},
	}
	snapshot := scan.PinnedSnapshotContext{SourceIdentity: identity, VirtualObjectID: 7, SchemaFingerprint: "schema-1", SnapshotID: "101", ManifestList: "manifest-101"}
	return snapshot, splits, earlyCloseParallelFactory{}, nil
}

type earlyCloseParallelFactory struct{}

func (earlyCloseParallelFactory) NewSplitReader(_ context.Context, split scan.ScanSplit) (scan.SplitReader, error) {
	return &earlyCloseSplitReader{split: split}, nil
}

type earlyCloseSplitReader struct {
	split scan.ScanSplit
	sent  bool
}

func (r *earlyCloseSplitReader) Open(context.Context, scan.ScanSplit) error { return nil }
func (r *earlyCloseSplitReader) Next(ctx context.Context) (scan.ExternalBatch, error) {
	if !r.sent {
		r.sent = true
		return scan.ExternalBatch{SplitID: r.split.SplitID, SnapshotID: r.split.SnapshotID, Rows: [][]types.Datum{{types.NewIntDatum(11)}}}, nil
	}
	<-ctx.Done()
	return scan.ExternalBatch{}, ctx.Err()
}
func (r *earlyCloseSplitReader) Close() error { return nil }
