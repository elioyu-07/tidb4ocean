package external_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestRestoreExternalObjectContextRejectsClosedRuntimeScope(t *testing.T) {
	identity, err := external.NewCatalogIdentity("catalog-1", []string{"analytics"}, "orders")
	require.NoError(t, err)
	objectContext, err := external.NewExternalObjectContext(identity, external.ExternalObjectContextInput{
		CatalogName: "lake", DatabaseName: identity.NamespaceKey(), SchemaID: 1,
		SchemaFingerprint: "schema-v1", MetadataLocation: "metadata.json", SnapshotID: 7,
		ManifestList: "manifest.avro", Provider: "pinned-auth-test", CredentialProfile: "cred-lake",
	})
	require.NoError(t, err)
	encoded, err := json.Marshal(objectContext)
	require.NoError(t, err)
	runtime := external.NewExternalRuntime(external.ExternalRuntimeOptions{})
	session := runtime.NewSessionScope("alice")
	ctx := external.WithExternalSessionScope(context.Background(), session)
	require.NoError(t, session.Close())
	_, err = external.RestoreExternalObjectContext(ctx, encoded)
	require.ErrorIs(t, err, external.ErrRuntimeScopeClosed)
}
