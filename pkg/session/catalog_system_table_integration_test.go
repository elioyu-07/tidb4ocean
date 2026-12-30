//go:build intest

// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package session_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestExternalCatalogSystemTableRoundTrip(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	registry := external.NewPersistentCatalogRegistryFromExecutor(tk.Session().GetRestrictedSQLExecutor())
	descriptor, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "iceberg-rest", "credential-lake")
	require.NoError(t, err)
	descriptor.Owner = "bootstrap"

	require.NoError(t, registry.Create(context.Background(), descriptor))
	tk.MustQuery("SELECT name, uuid, provider, credential_profile, owner, version FROM mysql.tidb_external_catalog").Check(
		testkit.Rows("lake catalog-1 iceberg-rest credential-lake bootstrap 1"),
	)

	loaded, err := registry.Get(context.Background(), descriptor.Name)
	require.NoError(t, err)
	loaded.Owner = "alice"
	require.NoError(t, registry.Update(context.Background(), loaded))
	tk.MustQuery("SELECT owner, version FROM mysql.tidb_external_catalog WHERE name = 'lake'").Check(
		testkit.Rows("alice 2"),
	)

	require.NoError(t, registry.Drop(context.Background(), descriptor.Name))
	tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_external_catalog").Check(testkit.Rows("0"))
}

func TestLakeDisabledDoesNotInstallExternalSystemTables(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(false)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.Error(t, tk.ExecToErr("SELECT COUNT(*) FROM mysql.tidb_external_catalog"))
	require.Error(t, tk.ExecToErr("SELECT COUNT(*) FROM information_schema.tidb_external_scan_metrics"))
}

func TestLakeDisabledHidesExistingExternalSystemTables(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// The mock store is bootstrapped with the optional table present, as an
	// already-running Lake-enabled cluster would be.
	require.NoError(t, tk.ExecToErr("SELECT COUNT(*) FROM mysql.tidb_external_catalog"))
	external.SetLakeCapabilityEnabled(false)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	require.Error(t, tk.ExecToErr("SELECT COUNT(*) FROM mysql.tidb_external_catalog"))
	tk.MustQuery("SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA='mysql' AND TABLE_NAME='tidb_external_catalog'").Check(testkit.Rows())
}
