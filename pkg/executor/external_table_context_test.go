// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestExternalTableReaderExecPassesPinnedContextToProvider(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("executor-pinned", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return executorPinnedProvider{}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("executor-pinned") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "executor-pinned",
	})
	require.NoError(t, err)

	tableInfo := &model.TableInfo{ID: 1001, ExternalConnector: "executor-pinned"}
	exec, err := newExternalTableReaderExecFromPlan(variable.NewSessionVars(nil), expression.NewSchema(), 1, tableInfo, nil, 0, &objectContext)
	require.NoError(t, err)
	require.NoError(t, exec.openReader(context.Background()))
	batch, err := exec.reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(101), batch.Rows[0][0].GetInt64())
	require.NoError(t, exec.Close())
}

func TestExternalTableReaderExecSynthesizesExtraHandleColumn(t *testing.T) {
	column := &expression.Column{ID: model.ExtraHandleID, Index: 1}
	exec := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(column), 1, &model.TableInfo{}, []*expression.Column{column}, 0)
	row, err := exec.projectRow([]types.Datum{types.NewIntDatum(7)})
	require.NoError(t, err)
	require.Len(t, row, 1)
	require.Equal(t, int64(0), row[0].GetInt64())
}

type executorPinnedProvider struct{}

func (executorPinnedProvider) NewReader(ctx context.Context, _ *model.TableInfo) (external.BatchReader, error) {
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(0)}}}}}.NewReader(ctx, nil)
}

func (executorPinnedProvider) NewReaderWithContext(ctx context.Context, objectContext external.ExternalObjectContext) (external.BatchReader, error) {
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(objectContext.SnapshotID)}}}}}.NewReader(ctx, nil)
}
