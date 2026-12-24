// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package core_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/test_driver"
	core "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

type catalogMaterializerForTest struct {
	view external.MaterializedExternalTable
}

func (m catalogMaterializerForTest) ResolveAndMaterializeCatalogTable(context.Context, external.CatalogTableReference) (external.MaterializedExternalTable, error) {
	return m.view, nil
}

func TestPreprocessUsesSessionDefaultCatalogAfterNativeMiss(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	p := parser.New()
	_ = test_driver.KindInt64 // register parser driver in this package
	stmt, err := p.ParseOneStmt("SELECT * FROM analytics.orders", "", "")
	require.NoError(t, err)
	selectStmt := stmt.(*ast.SelectStmt)
	tableName := selectStmt.From.TableRefs.Left.(*ast.TableSource).Source.(*ast.TableName)

	catalog, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "cred-lake")
	require.NoError(t, err)
	identity, err := external.NewCatalogIdentity(catalog.UUID, []string{"analytics"}, "orders")
	require.NoError(t, err)
	resolved := external.ResolvedExternalTable{Catalog: catalog, Identity: identity, LogicalDatabase: identity.NamespaceKey(), VirtualObjectID: identity.VirtualObjectID()}
	view, err := external.MaterializeExternalTable(resolved, external.ExternalObjectContextInput{
		SchemaID: 1, SchemaFingerprint: "schema-1", MetadataLocation: "metadata.json", SnapshotID: 1, ManifestList: "manifest.avro",
	}, []*model.ColumnInfo{{ID: 1, Name: pmodel.NewCIStr("id"), State: model.StatePublic, FieldType: *types.NewFieldType(mysql.TypeLonglong)}})
	require.NoError(t, err)
	external.SetCatalogSession(tk.Session(), external.CatalogSession{DefaultCatalog: "lake"})
	tk.Session().SetValue(external.CatalogReferenceMaterializerKey{}, catalogMaterializerForTest{view: view})

	nodeW := resolve.NewNodeW(stmt)
	err = core.Preprocess(context.Background(), tk.Session(), nodeW, core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: infoschema.MockInfoSchema(nil)}))
	require.NoError(t, err)
	resolvedName := nodeW.GetResolveContext().GetTableName(tableName)
	require.NotNil(t, resolvedName)
	require.Equal(t, "lake", resolvedName.TableInfo.ExternalCatalogProfile)
	require.Equal(t, int64(1), resolvedName.TableInfo.Columns[0].ID)
}
