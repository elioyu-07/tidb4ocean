package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMixedJoinExternalPlanPolicyNativeNoop(t *testing.T) {
	decision := mixedJoinExternalPlanDecision(nil)
	require.True(t, decision.Native)
	require.Empty(t, decision.RejectedAlternatives)
}
