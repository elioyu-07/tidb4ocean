//go:build intest

// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package core_test

import (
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
