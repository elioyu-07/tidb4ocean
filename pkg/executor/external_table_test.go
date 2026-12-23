// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestMockExternalTableEndToEnd(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	tk.MustExec("use test")
	tk.MustExec("CREATE EXTERNAL TABLE orders (id INT, amount INT)")

	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("orders"),
	)
	require.NoError(t, err)
	require.True(t, tableInfo.Meta().IsExternal)
	external.RegisterProvider(tableInfo.Meta().ID, external.MockProvider{
		Batches: []external.ExternalBatch{{
			Rows: [][]types.Datum{
				{types.NewIntDatum(1), types.NewIntDatum(10)},
				{types.NewIntDatum(2), types.NewIntDatum(20)},
			},
		}},
	})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })

	tk.MustQuery("SELECT id, amount FROM orders ORDER BY id").Check(testkit.Rows("1 10", "2 20"))
	tk.MustQuery("SELECT id FROM orders ORDER BY id").Check(testkit.Rows("1", "2"))
	tk.MustQuery("SELECT amount FROM orders WHERE id = 2").Check(testkit.Rows("20"))
	tk.MustQuery("SELECT id, amount FROM orders WHERE id = 2").Check(testkit.Rows("2 20"))

	// Turning the optional Lake Capability off does not alter a representative
	// Native Table query.
	tk.MustExec("CREATE TABLE native_orders (id INT PRIMARY KEY, amount INT)")
	tk.MustExec("INSERT INTO native_orders VALUES (1, 100), (2, 200)")
	external.SetLakeCapabilityEnabled(false)
	tk.MustQuery("SELECT id, amount FROM native_orders ORDER BY id").Check(testkit.Rows("1 100", "2 200"))
}
