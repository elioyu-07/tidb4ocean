package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestExternalRuntimeDisabledFailsBeforeProviderLookup(t *testing.T) {
	external.SetLakeCapabilityEnabled(false)
	require.ErrorIs(t, external.ValidateReader(nil), external.ErrCapabilityDisabled)
}
