// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestNewReaderWithObjectContextUsesPinnedProvider(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("pinned-test", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return pinnedTestProvider{}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("pinned-test") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "pinned-test",
	})
	require.NoError(t, err)

	reader, err := external.NewReaderWithObjectContext(context.Background(), &model.TableInfo{
		ID: 45, ExternalConnector: "pinned-test",
	}, objectContext)
	require.NoError(t, err)
	require.NoError(t, reader.Open(context.Background()))
	batch, err := reader.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(101), batch.Rows[0][0].GetInt64())
}

func TestNewReaderWithObjectContextFailsClosedForLegacyProvider(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("legacy-test", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(1)}}}}}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("legacy-test") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "legacy-test",
	})
	require.NoError(t, err)

	_, err = external.NewReaderWithObjectContext(context.Background(), &model.TableInfo{
		ID: 46, ExternalConnector: "legacy-test",
	}, objectContext)
	require.ErrorIs(t, err, external.ErrPinnedProviderNotSupported)
}

func TestNewReaderWithObjectContextRechecksCatalogAuthorization(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	external.RegisterConnector("pinned-auth-test", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return pinnedTestProvider{}, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("pinned-auth-test") })

	descriptor, err := external.NewExternalCatalogDescriptor("lake", "catalog-1", "pinned-auth-test", "cred-lake")
	require.NoError(t, err)
	identity, err := external.NewCatalogIdentity(descriptor.UUID, []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		CatalogName: "lake", DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: descriptor.Provider,
		CredentialProfile: descriptor.CredentialProfile,
	})
	require.NoError(t, err)

	authorizer := external.NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", descriptor)
	authorizer.GrantSelect("alice", identity)
	reader, err := external.NewReaderWithObjectContext(
		external.WithCatalogAuthorization(context.Background(), "alice", authorizer),
		&model.TableInfo{ID: 47, ExternalConnector: "pinned-auth-test"}, objectContext,
	)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	_, err = external.NewReaderWithObjectContext(context.Background(), &model.TableInfo{ID: 49, ExternalConnector: "pinned-auth-test"}, objectContext)
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)

	_, err = external.NewReaderWithObjectContext(
		external.WithCatalogAuthorization(context.Background(), "bob", authorizer),
		&model.TableInfo{ID: 48, ExternalConnector: "pinned-auth-test"}, objectContext,
	)
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)
}

func TestRestoreExternalObjectContextRechecksAuthorization(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		CatalogName: "lake", DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 7, ManifestList: "manifest.avro", Provider: "pinned-auth-test", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	encoded, err := json.Marshal(objectContext)
	require.NoError(t, err)
	authorizer := external.NewMemoryCatalogAuthorizer()
	authorizer.GrantUsage("alice", external.ExternalCatalogDescriptor{Name: "lake", UUID: "catalog-1", Provider: "pinned-auth-test", CredentialProfile: "cred-lake"})
	authorizer.GrantSelect("alice", identity)
	restored, err := external.RestoreExternalObjectContext(external.WithCatalogAuthorization(context.Background(), "alice", authorizer), encoded)
	require.NoError(t, err)
	require.Equal(t, int64(7), restored.SnapshotID)
	_, err = external.RestoreExternalObjectContext(external.WithCatalogAuthorization(context.Background(), "bob", authorizer), encoded)
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)
}

type pinnedTestProvider struct{}

func (pinnedTestProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(0)}}}}}.NewReader(context.Background(), nil)
}

func (pinnedTestProvider) NewReaderWithContext(_ context.Context, objectContext external.ExternalObjectContext) (external.BatchReader, error) {
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{{types.NewIntDatum(objectContext.SnapshotID)}}}}}.NewReader(context.Background(), nil)
}

func TestNewReaderWithPushdownUsesOnePinnedContextAndResidual(t *testing.T) {
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	provider := &pushdownTestProvider{}
	external.RegisterConnector("pushdown-test", func(context.Context, *model.TableInfo) (external.TableProvider, error) {
		return provider, nil
	})
	t.Cleanup(func() { external.UnregisterConnector("pushdown-test") })

	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		DatabaseName: identity.NamespaceKey(), SchemaID: 1, SchemaFingerprint: "schema-v1",
		MetadataLocation: "metadata.json", SnapshotID: 101, ManifestList: "manifest-101", Provider: "pushdown-test",
	})
	require.NoError(t, err)
	pinned := &externalscan.PinnedSnapshotContext{
		SourceIdentity:  externalscan.SourceIdentity{CatalogUUID: identity.CatalogUUID, Namespace: identity.Namespace, Table: identity.Table},
		VirtualObjectID: 1, SchemaFingerprint: "schema-v1", SnapshotID: "101", ManifestList: "manifest-101",
	}
	reader, negotiated, err := external.NewReaderWithPushdown(context.Background(), &model.TableInfo{ID: 48, ExternalConnector: "pushdown-test"}, objectContext, external.PushdownRequest{
		Projection: []int{1}, Filter: "id = 1 AND unsupported_fn(v)", SnapshotContext: pinned,
	})
	require.NoError(t, err)
	require.Equal(t, "id = 1", negotiated.AcceptedFilter)
	require.Equal(t, "unsupported_fn(v)", negotiated.ResidualFilter)
	require.Same(t, pinned, provider.request.SnapshotContext)
	require.NoError(t, reader.Close())
}

type pushdownTestProvider struct{ request external.NegotiatedPushdown }

func (p *pushdownTestProvider) NewReader(context.Context, *model.TableInfo) (external.BatchReader, error) {
	return external.MockProvider{}.NewReader(context.Background(), nil)
}

func (p *pushdownTestProvider) Capabilities(context.Context, external.ExternalObjectContext) (external.CapabilitySet, error) {
	return external.CapabilitySet{Bits: external.CapabilityProjection | external.CapabilityFilter, FilterOperations: []external.FilterOperation{external.FilterEqual}}, nil
}

func (p *pushdownTestProvider) NewReaderWithPushdown(_ context.Context, _ external.ExternalObjectContext, request external.NegotiatedPushdown) (external.BatchReader, error) {
	p.request = request
	return external.MockProvider{}.NewReader(context.Background(), nil)
}
