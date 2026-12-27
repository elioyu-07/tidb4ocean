package iceberg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveFieldIDUsesCurrentNameButReturnsStableID(t *testing.T) {
	bindings, err := BuildFieldBindings(Schema{SchemaID: 1, Fields: []Field{{ID: 42, Name: "renamed", Type: "string"}}})
	require.NoError(t, err)
	id, ok := ResolveFieldID(bindings, "renamed")
	require.True(t, ok)
	require.Equal(t, 42, id)
	_, ok = ResolveFieldID(bindings, "old_name")
	require.False(t, ok)
}

func TestFieldIDSurvivesRenameAndReorder(t *testing.T) {
	bindings, err := BuildFieldBindings(Schema{SchemaID: 2, Fields: []Field{{ID: 7, Name: "new_name", Type: "string"}, {ID: 3, Name: "id", Type: "long"}}})
	require.NoError(t, err)
	nameID, ok := ResolveFieldID(bindings, "new_name")
	require.True(t, ok)
	require.Equal(t, 7, nameID)
	require.Equal(t, 0, bindings[7].Ordinal)
	require.Equal(t, 1, bindings[3].Ordinal)
}
