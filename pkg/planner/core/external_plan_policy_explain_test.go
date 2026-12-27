package core

import (
	"testing"

	lakeexternal "github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestExternalPolicyDecisionContainsNoSensitiveValues(t *testing.T) {
	decision := lakeexternal.ConservativeExternalPlanPolicy{}.Decide(lakeexternal.ExternalPlanInput{
		HasExternalScan: true, UnknownExternalCost: true, RequestedKeyPushdown: true,
	})
	require.NotContains(t, decision.RejectedAlternatives[0], "secret")
	require.NotContains(t, decision.RejectedAlternatives[0], "http")
}
