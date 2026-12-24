// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogIdentityCanonicalizesNamespaceWithoutCollisions(t *testing.T) {
	first, err := NewCatalogIdentity("catalog-1", []string{"a", "bc"}, "orders")
	require.NoError(t, err)
	second, err := NewCatalogIdentity("catalog-1", []string{"ab", "c"}, "orders")
	require.NoError(t, err)
	require.NotEqual(t, first.NamespaceKey(), second.NamespaceKey())
	require.NotEqual(t, first.Canonical(), second.Canonical())
	require.NotEqual(t, first.VirtualObjectID(), second.VirtualObjectID())

	identity := mustCatalogIdentity(t, "catalog-1", []string{"analytics", "sales"}, "orders")
	require.Equal(t, "9:analytics|5:sales", identity.NamespaceKey())
	decoded, err := DecodeNamespaceKey(identity.NamespaceKey())
	require.NoError(t, err)
	require.Equal(t, identity.Namespace, decoded)
}

func TestCatalogIdentityRejectsEmptyOrNulParts(t *testing.T) {
	_, err := NewCatalogIdentity("", []string{"analytics"}, "orders")
	require.ErrorIs(t, err, ErrInvalidCatalogIdentity)
	_, err = NewCatalogIdentity("catalog-1", []string{"analytics", ""}, "orders")
	require.ErrorIs(t, err, ErrInvalidCatalogIdentity)
	_, err = NewCatalogIdentity("catalog-1", []string{"analytics\x00sales"}, "orders")
	require.ErrorIs(t, err, ErrInvalidCatalogIdentity)
	_, err = NewCatalogIdentity("catalog-1", []string{"analytics"}, "")
	require.ErrorIs(t, err, ErrInvalidCatalogIdentity)
}

func TestExternalObjectContextPinsSnapshotAndNeverCarriesSecret(t *testing.T) {
	identity := mustCatalogIdentity(t, "catalog-1", []string{"analytics", "sales"}, "orders")
	ctx, err := NewExternalObjectContext(identity, ExternalObjectContextInput{
		DatabaseName:      identity.NamespaceKey(),
		SchemaID:          7,
		SchemaFingerprint: "schema-v7",
		MetadataLocation:  "s3://warehouse/orders/metadata.json",
		SnapshotID:        101,
		ManifestList:      "s3://warehouse/orders/manifest-101.avro",
		Provider:          "iceberg-rest",
		CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	require.Equal(t, int64(101), ctx.SnapshotID)
	require.Equal(t, identity.VirtualObjectID(), ctx.VirtualObjectID)

	encoded, err := json.Marshal(ctx)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "secret")
	require.NotContains(t, string(encoded), "access_key")

	decoded, err := UnmarshalExternalObjectContext(encoded)
	require.NoError(t, err)
	require.Equal(t, ctx, decoded)
}

func TestExternalObjectContextRejectsIdentityOrSnapshotDrift(t *testing.T) {
	identity := mustCatalogIdentity(t, "catalog-1", []string{"analytics"}, "orders")
	ctx, err := NewExternalObjectContext(identity, ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 10, ManifestList: "manifest.avro", Provider: "iceberg-rest",
	})
	require.NoError(t, err)
	ctx.VirtualObjectID = "ext-v1-drift"
	require.ErrorIs(t, ctx.Validate(), ErrExternalObjectContextMismatch)

	ctx.VirtualObjectID = identity.VirtualObjectID()
	ctx.SnapshotID = 0
	require.ErrorIs(t, ctx.Validate(), ErrExternalObjectContextInvalid)
}

func TestExternalObjectContextRejectsUnknownSerializedFields(t *testing.T) {
	_, err := UnmarshalExternalObjectContext([]byte(`{"identity":{"catalog_uuid":"catalog-1","namespace":["analytics"],"table":"orders"},"secret":"do-not-accept"}`))
	require.ErrorIs(t, err, ErrExternalObjectContextInvalid)
}

func mustCatalogIdentity(t *testing.T, catalog string, namespace []string, table string) CatalogIdentity {
	t.Helper()
	identity, err := NewCatalogIdentity(catalog, namespace, table)
	require.NoError(t, err)
	return identity
}
