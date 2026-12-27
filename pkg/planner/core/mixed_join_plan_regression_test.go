//go:build intest

// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package core_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	metamodel "github.com/pingcap/tidb/pkg/meta/model"
	parsermodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// TestMixedJoinDefaultRejectsUnsafeIndexJoin is the planner regression for the
// real mixed shape: an external fact scan on the outer side and a small TiKV
// dimension on the inner side. Without the logical-side safety check, this
// shape could still pick IndexJoin because the physical candidate has not yet
// attached its children when join alternatives are filtered.
func TestMixedJoinDefaultRejectsUnsafeIndexJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "mixed-plan-catalog"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "mixed-plan-credential"}))
	external.RegisterIdentityProvider(external.ExternalIdentity{
		Connector: "mock", CatalogProfile: "mixed-plan-catalog", Namespace: "analytics",
		Table: "fact", CredentialProfile: "mixed-plan-credential",
	}, external.MockProvider{SchemaColumns: []*metamodel.ColumnInfo{{
		Name: parsermodel.NewCIStr("id"), Offset: 0, State: metamodel.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeLonglong),
	}, {
		Name: parsermodel.NewCIStr("payload"), Offset: 1, State: metamodel.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeVarchar),
	}}})
	tk.MustExec("USE test")
	tk.MustExec("CREATE TABLE dim (id BIGINT PRIMARY KEY, grp INT, KEY(id))")
	tk.MustExec("CREATE EXTERNAL TABLE fact WITH (connector='mock', catalog_profile='mixed-plan-catalog', namespace='analytics', table='fact', credential_profile='mixed-plan-credential')")

	plan := tk.MustQuery("EXPLAIN SELECT d.grp, COUNT(*) FROM fact f JOIN dim d ON f.id = d.id GROUP BY d.grp")
	var text []string
	for _, row := range plan.Rows() {
		for _, value := range row {
			text = append(text, value.(string))
		}
	}
	planText := strings.Join(text, "\n")
	require.Contains(t, planText, "HashJoin")
	require.NotContains(t, planText, "IndexJoin")
	require.Contains(t, planText, "rejected-alternatives:index_join(unknown_external_cost:")
}

// Native-only plans remain unchanged while the Lake safety gate is enabled;
// the gate must not remove an IndexJoin when its ordinary native cost wins.
func TestNativeJoinKeepsIndexJoinWithLakeCapability(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	tk.MustExec("USE test")
	tk.MustExec("CREATE TABLE join_small (id BIGINT PRIMARY KEY, KEY(id))")
	tk.MustExec("CREATE TABLE join_large (id BIGINT PRIMARY KEY, KEY(id))")
	tk.MustExec("INSERT INTO join_small VALUES (1), (2)")
	values := make([]string, 0, 100)
	for i := 1; i <= 100; i++ {
		values = append(values, fmt.Sprintf("(%d)", i))
	}
	tk.MustExec("INSERT INTO join_large VALUES " + strings.Join(values, ","))
	tk.MustExec("ANALYZE TABLE join_small")
	tk.MustExec("ANALYZE TABLE join_large")

	plan := tk.MustQuery("EXPLAIN SELECT /*+ NO_MERGE_JOIN(s, l) NO_HASH_JOIN(s, l) */ STRAIGHT_JOIN s.id FROM join_small s JOIN join_large l ON s.id = l.id")
	var text []string
	for _, row := range plan.Rows() {
		for _, value := range row {
			text = append(text, value.(string))
		}
	}
	require.Contains(t, strings.Join(text, "\n"), "IndexJoin")
}

// Cost factors must be sufficient to make IndexJoin the ordinary winner; this
// regression intentionally uses no join-method hint so the test proves the
// candidate survives cost-based enumeration rather than merely honoring a
// forced plan.
func TestNativeJoinCostWinnerKeepsIndexJoinWithoutHint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	t.Cleanup(func() {
		tk.MustExec("set @@session.tidb_opt_index_join_cost_factor=default")
		tk.MustExec("set @@session.tidb_opt_hash_join_cost_factor=default")
		tk.MustExec("set @@session.tidb_opt_merge_join_cost_factor=default")
	})
	tk.MustExec("USE test")
	tk.MustExec("CREATE TABLE join_small_cost (id BIGINT PRIMARY KEY, KEY(id))")
	tk.MustExec("CREATE TABLE join_large_cost (id BIGINT PRIMARY KEY, KEY(id))")
	tk.MustExec("INSERT INTO join_small_cost VALUES (1), (2)")
	values := make([]string, 0, 100)
	for i := 1; i <= 100; i++ {
		values = append(values, fmt.Sprintf("(%d)", i))
	}
	tk.MustExec("INSERT INTO join_large_cost VALUES " + strings.Join(values, ","))
	tk.MustExec("ANALYZE TABLE join_small_cost")
	tk.MustExec("ANALYZE TABLE join_large_cost")
	tk.MustExec("set @@session.tidb_cost_model_version=2")
	tk.MustExec("set @@session.tidb_opt_index_join_cost_factor=0.1")
	tk.MustExec("set @@session.tidb_opt_hash_join_cost_factor=100")
	tk.MustExec("set @@session.tidb_opt_merge_join_cost_factor=100")

	plan := tk.MustQuery("EXPLAIN SELECT s.id FROM join_small_cost s JOIN join_large_cost l ON s.id = l.id")
	var text []string
	for _, row := range plan.Rows() {
		for _, value := range row {
			text = append(text, value.(string))
		}
	}
	require.Contains(t, strings.Join(text, "\n"), "IndexJoin")
}
