package external

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiagnosticSinkRedactsSensitiveFields(t *testing.T) {
	sink := NewDiagnosticSink()
	require.NoError(t, sink.Set("snapshot_id", "101"))
	require.NoError(t, sink.Set("schema_fingerprint", "sha256:abc"))
	require.ErrorIs(t, sink.Set("credential", "secret-value"), ErrDiagnosticSensitiveField)
	require.ErrorIs(t, sink.Set("endpoint", "http://secret.example"), ErrDiagnosticSensitiveField)
	require.ErrorIs(t, sink.Set("sql", "select secret"), ErrDiagnosticSensitiveField)
	got := sink.Snapshot()
	require.Equal(t, "101", got.Fields["snapshot_id"])
	require.NotContains(t, got.String(), "secret")
}
