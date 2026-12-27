// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package core

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestPhysicalTableScanStoresValidatedExternalObjectContext(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "iceberg-rest",
	})
	require.NoError(t, err)

	scan := &PhysicalTableScan{}
	require.NoError(t, scan.SetExternalObjectContext(objectContext))
	require.NotNil(t, scan.ExternalObjectContext)
	require.Equal(t, objectContext, *scan.ExternalObjectContext)
}

func TestPhysicalTableScanStoresExternalPlannerStats(t *testing.T) {
	scan := &PhysicalTableScan{}
	stats := external.ExternalPlannerStats{Rows: 10, RowsKnown: true, Bytes: 100, BytesKnown: true, FilesSelected: 2, FilesPruned: 1, SnapshotID: "101", SchemaFingerprint: "schema-v1"}
	require.NoError(t, scan.SetExternalPlannerStats(stats))
	require.NotNil(t, scan.ExternalPlannerStats)
	require.Equal(t, int64(100), scan.ExternalPlannerStats.Bytes)
	info := externalPlannerStatsExplainInfo(scan.ExternalPlannerStats)
	require.Contains(t, info, "rows=10")
	require.Contains(t, info, "bytes=100")
}

func TestPhysicalTableScanRejectsInvalidExternalObjectContext(t *testing.T) {
	scan := &PhysicalTableScan{}
	invalid := external.ExternalObjectContext{SnapshotID: 0}
	require.ErrorIs(t, scan.SetExternalObjectContext(invalid), external.ErrExternalObjectContextInvalid)
	require.Nil(t, scan.ExternalObjectContext)
}

func TestPhysicalTableScanInvokesStatementResolverHook(t *testing.T) {
	ctx := mock.NewContext()
	ctx.SetValue(external.CatalogStatementResolverKey{}, plannerStatementResolverForTest{})
	ds := (&logicalop.DataSource{TableInfo: &model.TableInfo{IsExternal: true}}).Init(ctx, 0)
	logicalScan := (&logicalop.LogicalTableScan{Source: ds}).Init(ctx, 0)

	physicalScan, err := GetPhysicalScan4LogicalTableScanWithContext(logicalScan, expression.NewSchema(), &property.StatsInfo{})
	require.NoError(t, err)
	require.NotNil(t, physicalScan.ExternalObjectContext)
	require.Equal(t, int64(101), physicalScan.ExternalObjectContext.SnapshotID)
}

func TestPhysicalTableScanExplainIncludesPinnedFactsWithoutCredential(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		CatalogName: "lake", DatabaseName: identity.NamespaceKey(), SchemaID: 7, SchemaFingerprint: "schema-v7",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest.avro", Provider: "iceberg-rest", CredentialProfile: "secret-profile",
	})
	require.NoError(t, err)
	info := externalContextExplainInfo(&objectContext, false)
	require.Contains(t, info, "snapshot=101")
	require.Contains(t, info, "schema-id=7")
	require.Contains(t, info, "schema-fingerprint=schema-v7")
	require.NotContains(t, info, "secret-profile")
}

type plannerStatementResolverForTest struct{}

func (plannerStatementResolverForTest) ResolveExternalTable(context.Context, *model.TableInfo) (external.ResolvedExternalTable, external.ExternalObjectContextInput, error) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	catalog, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	if err != nil {
		return external.ResolvedExternalTable{}, external.ExternalObjectContextInput{}, err
	}
	return external.ResolvedExternalTable{
			Catalog: catalog, Identity: identity, LogicalDatabase: identity.NamespaceKey(), VirtualObjectID: identity.VirtualObjectID(),
		}, external.ExternalObjectContextInput{
			SchemaID: 1, SchemaFingerprint: "schema-v1", MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101",
		}, nil
}

func TestPhysicalTableScanExplainIDUsesConnectorDisplayName(t *testing.T) {
	external.RegisterConnectorDisplayName("iceberg-rest", "Iceberg")
	t.Cleanup(func() { external.UnregisterConnectorDisplayName("iceberg-rest") })

	ctx := mock.NewContext()
	ctx.GetSessionVars().StmtCtx.IgnoreExplainIDSuffix = true
	scan := (&PhysicalTableScan{
		Table: &model.TableInfo{
			Name:              pmodel.NewCIStr("orders"),
			IsExternal:        true,
			ExternalConnector: "iceberg-rest",
		},
		DBName: pmodel.NewCIStr("analytics"),
	}).Init(ctx, 0)
	require.Equal(t, "IcebergTableFullScan", scan.ExplainID().String())
	require.Equal(t, "TableFullScan", scan.TP())

	native := (&PhysicalTableScan{
		Table:  &model.TableInfo{Name: pmodel.NewCIStr("orders")},
		DBName: pmodel.NewCIStr("analytics"),
	}).Init(ctx, 0)
	require.Equal(t, "TableFullScan", native.ExplainID().String())
}

func TestPhysicalTableScanUnknownConnectorExplainIDFallsBack(t *testing.T) {
	ctx := mock.NewContext()
	ctx.GetSessionVars().StmtCtx.IgnoreExplainIDSuffix = true
	scan := (&PhysicalTableScan{
		Table: &model.TableInfo{
			Name:              pmodel.NewCIStr("orders"),
			IsExternal:        true,
			ExternalConnector: "unknown-provider",
		},
		DBName: pmodel.NewCIStr("analytics"),
	}).Init(ctx, 0)
	require.Equal(t, "ExternalTableFullScan", scan.ExplainID().String())
}

func TestPhysicalTableReaderExplainInfoReferencesConnectorDisplayName(t *testing.T) {
	external.RegisterConnectorDisplayName("iceberg-rest", "Iceberg")
	t.Cleanup(func() { external.UnregisterConnectorDisplayName("iceberg-rest") })

	ctx := mock.NewContext()
	ctx.GetSessionVars().StmtCtx.IgnoreExplainIDSuffix = true
	scan := (&PhysicalTableScan{
		Table: &model.TableInfo{
			Name:              pmodel.NewCIStr("orders"),
			IsExternal:        true,
			ExternalConnector: "iceberg-rest",
		},
		DBName: pmodel.NewCIStr("analytics"),
	}).Init(ctx, 0)
	reader := (&PhysicalTableReader{}).Init(ctx, 0)
	reader.SetChildren(scan)
	require.Equal(t, "data:IcebergTableFullScan", reader.ExplainInfo())
}
