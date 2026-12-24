//go:build intest

// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestCreateExternalCatalogDDLStoresSecretFreeDescriptor(t *testing.T) {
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
