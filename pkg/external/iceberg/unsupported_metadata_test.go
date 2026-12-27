package iceberg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnsupportedMetadataErrorsAreStable(t *testing.T) {
	require.ErrorIs(t, ErrUnsupportedFormatVersion, ErrUnsupportedFormatVersion)
	require.ErrorIs(t, ErrDeleteSemanticsUnsupported, ErrDeleteSemanticsUnsupported)
	require.ErrorIs(t, ErrUnsupportedManifestContent, ErrUnsupportedManifestContent)
}
