package core

import (
	lakeexternal "github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
)

// mixedJoinExternalPlanDecision is the planner adapter for the source-neutral
// external policy. Keeping this translation in one file prevents connector and
// runtime details from spreading through physical-plan enumeration.
func mixedJoinExternalPlanDecision(join *logicalop.LogicalJoin) lakeexternal.ExternalPlanDecision {
	if join == nil {
		return lakeexternal.NoopExternalPlanPolicy{}.Decide(lakeexternal.ExternalPlanInput{NativeOnly: true})
	}
	hasExternal := logicalPlanHasExternalScan(join)
	if !hasExternal {
		return lakeexternal.NoopExternalPlanPolicy{}.Decide(lakeexternal.ExternalPlanInput{NativeOnly: true})
	}
	return lakeexternal.ConservativeExternalPlanPolicy{}.Decide(lakeexternal.ExternalPlanInput{
		HasExternalScan:     true,
		UnknownExternalCost: len(logicalJoinPlanningUnknownExternalCostReasons(join)) > 0,
		StaleExternalCost:   false,
	})
}
