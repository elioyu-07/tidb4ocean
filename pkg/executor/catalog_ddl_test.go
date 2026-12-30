//go:build intest

// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor_test

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestCreateExternalCatalogDDLStoresSecretFreeDescriptor(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='cred-lake', owner='alice')")
	tk.MustQuery("SELECT name, provider, credential_profile, owner, version FROM mysql.tidb_external_catalog").Check(
		testkit.Rows("lake iceberg-rest cred-lake alice 1"),
	)

	_, err := tk.Exec("CREATE EXTERNAL CATALOG blocked WITH (provider='iceberg-rest', credential_profile='cred-lake', secret='raw-secret')")
	require.Error(t, err)
	require.Contains(t, err.Error(), "server-side")

	tk.MustExec("CREATE EXTERNAL CATALOG IF NOT EXISTS lake WITH (provider='iceberg-rest', credential_profile='cred-lake')")
	tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_external_catalog").Check(testkit.Rows("1"))
	tk.MustExec("ALTER EXTERNAL CATALOG lake SET (owner='bob')")
	tk.MustQuery("SELECT owner, version FROM mysql.tidb_external_catalog WHERE name='lake'").Check(testkit.Rows("bob 2"))
	tk.MustExec("DROP EXTERNAL CATALOG IF EXISTS lake")
	tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_external_catalog").Check(testkit.Rows("0"))
}

func TestExternalCatalogDDLPrivilegesAreOwnerScoped(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("CREATE USER 'catalog_creator'@'localhost', 'catalog_owner'@'localhost', 'catalog_other'@'localhost'")
	root.MustExec("GRANT CREATE ON *.* TO 'catalog_creator'@'localhost'")

	noPrivilege := testkit.NewTestKit(t, store)
	require.NoError(t, noPrivilege.Session().Auth(&auth.UserIdentity{Username: "catalog_other", Hostname: "localhost"}, nil, nil, nil))
	_, err := noPrivilege.Exec("CREATE EXTERNAL CATALOG denied WITH (provider='iceberg-rest', credential_profile='cred-lake')")
	require.Error(t, err)
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)

	creator := testkit.NewTestKit(t, store)
	require.NoError(t, creator.Session().Auth(&auth.UserIdentity{Username: "catalog_creator", Hostname: "localhost"}, nil, nil, nil))
	creator.MustExec("CREATE EXTERNAL CATALOG owned WITH (provider='iceberg-rest', credential_profile='cred-lake', owner='catalog_owner')")

	other := testkit.NewTestKit(t, store)
	require.NoError(t, other.Session().Auth(&auth.UserIdentity{Username: "catalog_other", Hostname: "localhost"}, nil, nil, nil))
	_, err = other.Exec("ALTER EXTERNAL CATALOG owned SET (provider='iceberg-rest')")
	require.Error(t, err)
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)
	_, err = other.Exec("DROP EXTERNAL CATALOG owned")
	require.Error(t, err)
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)

	owner := testkit.NewTestKit(t, store)
	require.NoError(t, owner.Session().Auth(&auth.UserIdentity{Username: "catalog_owner", Hostname: "localhost"}, nil, nil, nil))
	owner.MustExec("ALTER EXTERNAL CATALOG owned SET (credential_profile='cred-owner')")
	owner.MustExec("DROP EXTERNAL CATALOG owned")
}

func TestSetCatalogStoresAndClearsSessionDefault(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='cred-lake')")

	tk.MustExec("SET CATALOG = 'lake'")
	require.Equal(t, "lake", external.CatalogSessionFromContext(tk.Session()).DefaultCatalog)

	_, err := tk.Exec("SET CATALOG = 'missing'")
	require.ErrorIs(t, err, external.ErrCatalogNotFound)
	require.Equal(t, "lake", external.CatalogSessionFromContext(tk.Session()).DefaultCatalog)

	tk.MustExec("SET CATALOG = DEFAULT")
	require.Empty(t, external.CatalogSessionFromContext(tk.Session()).DefaultCatalog)
}

func TestCatalogQualifiedNameFailsClosedBeforeNativeResolution(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	_, err := tk.Exec("SELECT * FROM lake.analytics.orders")
	require.ErrorIs(t, err, external.ErrCatalogResolverNotReady)
}

func TestCatalogKeywordRemainsNativeIdentifier(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("lake-%t", enabled), func(t *testing.T) {
			external.SetLakeCapabilityEnabled(enabled)
			tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
			tk.MustExec("USE test")
			tk.MustExec("CREATE TABLE catalog(id INT)")
			tk.MustExec("INSERT INTO catalog VALUES (1)")
			tk.MustQuery("SELECT catalog.id FROM catalog WHERE catalog.id=1").Check(testkit.Rows("1"))
		})
	}
	external.SetLakeCapabilityEnabled(previous)
}
