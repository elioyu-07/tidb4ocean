package iceberg

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestIcebergProviderContractCapabilitiesAreExplicit(t *testing.T) {
	provider := &Provider{}
	caps, err := provider.Capabilities(context.Background(), external.ExternalObjectContext{})
	require.NoError(t, err)
	require.True(t, caps.Supports(external.CapabilityProjection))
	require.True(t, caps.Supports(external.CapabilityFilter))
	require.True(t, caps.Supports(external.CapabilityLimit))
	require.True(t, caps.Supports(external.CapabilityMetadataPruning))
	require.True(t, caps.Supports(external.CapabilityJoinKeyCollection))
	require.True(t, caps.SupportsFilterOperation(external.FilterGreaterEqual))
	require.True(t, caps.SupportsMetadataOperation(external.MetadataRowGroup))
}
