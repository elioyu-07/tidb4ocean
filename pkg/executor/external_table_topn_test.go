// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor_test

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func setupExternalTopN(t *testing.T, columns string) (*testkit.TestKit, *testkit.TestKit, int64) {
	t.Helper()
	store := testkit.CreateMockStore(t)
	tk, verifier := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "topn-catalog"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "topn-credential", Secret: "mock"}))
	tk.MustExec("use test")
	verifier.MustExec("use test")
	tk.MustExec("CREATE EXTERNAL TABLE src (" + columns + ") WITH (connector='mock', catalog_profile='topn-catalog', namespace='analytics', table='src', credential_profile='topn-credential')")
	table, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), model.NewCIStr("test"), model.NewCIStr("src"))
	require.NoError(t, err)
	id := table.Meta().ID
	t.Cleanup(func() { external.UnregisterProvider(id) })
	return tk, verifier, id
}

func TestExternalTopNProjection(t *testing.T) {
	a, b := types.MakeDatums(int64(1), int64(90)), types.MakeDatums(int64(2), int64(10))
	for _, tc := range []struct {
		name  string
		batch external.ExternalBatch
	}{
		{"full rows", external.ExternalBatch{Rows: [][]types.Datum{a, b}}},
		{"datum columns", external.ExternalBatch{Columnar: &external.ColumnarBatch{RowCount: 2, Columns: [][]types.Datum{{a[0], b[0]}, {a[1], b[1]}}}}},
		{"reordered vectors", external.ExternalBatch{Columnar: &external.ColumnarBatch{
			RowCount: 2, Projection: []int{1, 0}, TypedColumns: []external.ColumnVector{
				external.NewInt64ColumnVector([]int64{90, 10}, nil), external.NewInt64ColumnVector([]int64{1, 2}, nil),
			},
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk, verifier, id := setupExternalTopN(t, "id bigint not null, k bigint not null")
			tk.MustExec("create table dst(k bigint)")

			external.RegisterProvider(id, external.MockProvider{Batches: []external.ExternalBatch{tc.batch}})
			const top = "select k from src order by k desc limit 1"
			tk.MustExec("insert into dst " + top)
			require.Equal(t, uint64(1), tk.Session().AffectedRows())
			tk.MustQuery("show warnings").Check(testkit.Rows())
			verifier.MustQuery("select k from dst").Check(testkit.Rows("90"))
			tk.MustQuery(top).Check(testkit.Rows("90"))
			tk.MustQuery(top + " offset 1").Check(testkit.Rows("10"))
			tk.MustQuery("select id,k from src order by k desc limit 1").Check(testkit.Rows("1 90"))
			tk.MustQuery("select k from src order by k+1 desc limit 1").Check(testkit.Rows("90"))
			tk.MustQuery("select s.id, d.k from src s join dst d on s.k=d.k order by s.id desc limit 1").Check(testkit.Rows("1 90"))
		})
	}
}

func TestExternalTopNNullPayload(t *testing.T) {
	tk, verifier, id := setupExternalTopN(t, "id bigint not null, k bigint unsigned not null, v bigint")
	tk.MustExec("create table dst(id bigint,k bigint unsigned,v bigint)")
	// The NULL is in a discarded row, not in either result. A missing fixed-width
	// slot still corrupts the following row before sorting.
	rows := [][]types.Datum{
		types.MakeDatums(int64(1), uint64(10), nil),
		types.MakeDatums(int64(2), uint64(90), int64(-1)),
		types.MakeDatums(int64(3), uint64(20), int64(42)),
	}
	for _, batch := range []external.ExternalBatch{
		{Rows: rows},
		{Columnar: &external.ColumnarBatch{RowCount: 3, TypedColumns: []external.ColumnVector{
			external.NewInt64ColumnVector([]int64{1, 2, 3}, nil),
			external.NewUint64ColumnVector([]uint64{10, 90, 20}, nil),
			external.NewInt64ColumnVector([]int64{0, -1, 42}, []bool{false, true, true}),
		}}},
	} {
		external.RegisterProvider(id, external.MockProvider{Batches: []external.ExternalBatch{batch}})
		tk.MustExec("delete from dst")
		const top = "select id,k,v from src order by k desc limit 2"
		tk.MustExec("insert into dst " + top)
		require.Equal(t, uint64(2), tk.Session().AffectedRows())
		tk.MustQuery("show warnings").Check(testkit.Rows())
		verifier.MustQuery("select id,k,v from dst order by id").Check(testkit.Rows("2 90 -1", "3 20 42"))
		tk.MustQuery(top).Check(testkit.Rows("2 90 -1", "3 20 42"))
		tk.MustQuery("select id,k,v from src where id>0 order by k limit 3").Check(testkit.Rows("1 10 <nil>", "3 20 42", "2 90 -1"))
	}
}

func TestExternalTopNReadFailure(t *testing.T) {
	tk, _, id := setupExternalTopN(t, "id bigint not null")
	external.RegisterProvider(id, failureProvider{reader: &failureReader{}})
	rs, err := tk.Exec("select id from src order by id desc limit 1")
	require.NoError(t, err)
	defer func() { require.NoError(t, rs.Close()) }()
	req := rs.NewChunk(nil)
	require.ErrorContains(t, rs.Next(context.Background(), req), "external source failed")
	require.Zero(t, req.NumRows())
}

func TestExternalTopNCancel(t *testing.T) {
	tk, _, id := setupExternalTopN(t, "id bigint not null, payload varchar(32)")
	reader := &columnarCancelReader{started: make(chan struct{}), secondRequested: make(chan struct{})}
	external.RegisterProvider(id, columnarCancelProvider{reader: reader})
	rs, err := tk.Exec("select id,payload from src order by id desc limit 1")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := rs.NewChunk(nil)
	errCh := make(chan error, 1)
	go func() { errCh <- rs.Next(ctx, req) }()
	select {
	case <-reader.secondRequested:
	case err := <-errCh:
		t.Fatalf("unexpected result before cancellation: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("did not request next batch")
	}
	cancel()
	select {
	case err = <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("TopN did not stop on cancellation")
	}
	require.Zero(t, req.NumRows())
	require.NoError(t, rs.Close())
	require.True(t, reader.closed.Load())
}

func TestExternalTopNInvalidProjection(t *testing.T) {
	tk, _, id := setupExternalTopN(t, "id bigint not null, k bigint not null")
	// A source cannot identify both physical columns as the same field.
	batch := &external.ColumnarBatch{RowCount: 1, Projection: []int{1, 1},
		Columns: [][]types.Datum{{types.NewIntDatum(1)}, {types.NewIntDatum(90)}}}
	external.RegisterProvider(id, external.MockProvider{Batches: []external.ExternalBatch{{Columnar: batch}}})
	tk.MustExec("create table dst(k bigint)")
	require.ErrorContains(t, tk.ExecToErr("insert into dst select k from src order by k desc limit 1"), "projection")
	tk.MustQuery("select k from dst").Check(testkit.Rows())
}
