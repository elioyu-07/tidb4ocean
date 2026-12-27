package external

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoopExternalPlanPolicyPreservesNativeBehavior(t *testing.T) {
	decision := NoopExternalPlanPolicy{}.Decide(ExternalPlanInput{NativeOnly: true})
	require.True(t, decision.Native)
	require.Empty(t, decision.RejectedAlternatives)
	require.False(t, decision.StaleStatistics)
}

func TestExternalPlanPolicyRejectsUnsafeKeyPushdownOnUnknownCost(t *testing.T) {
	decision := ConservativeExternalPlanPolicy{}.Decide(ExternalPlanInput{
		HasExternalScan: true, UnknownExternalCost: true, RequestedKeyPushdown: true,
	})
	require.True(t, decision.StaleStatistics)
	require.False(t, decision.KeyPushdownAccepted)
	require.Contains(t, decision.RejectedAlternatives, "join_key_collection(unknown_external_cost)")
}
