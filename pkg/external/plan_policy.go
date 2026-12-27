package external

// ExternalPlanInput is the source-neutral information needed for a mixed-plan
// policy decision. Generic planner code may supply richer adapters later.
type ExternalPlanInput struct {
	NativeOnly           bool
	HasExternalScan      bool
	UnknownExternalCost  bool
	StaleExternalCost    bool
	RequestedKeyPushdown bool
}

type ExternalPlanDecision struct {
	Native               bool
	StaleStatistics      bool
	KeyPushdownAccepted  bool
	RejectedAlternatives []string
}

type ExternalPlanPolicy interface {
	Decide(ExternalPlanInput) ExternalPlanDecision
}

type NoopExternalPlanPolicy struct{}

func (NoopExternalPlanPolicy) Decide(input ExternalPlanInput) ExternalPlanDecision {
	return ExternalPlanDecision{Native: input.NativeOnly}
}

type ConservativeExternalPlanPolicy struct{}

func (ConservativeExternalPlanPolicy) Decide(input ExternalPlanInput) ExternalPlanDecision {
	decision := ExternalPlanDecision{Native: input.NativeOnly, StaleStatistics: input.UnknownExternalCost || input.StaleExternalCost}
	if input.NativeOnly || !input.HasExternalScan || !input.RequestedKeyPushdown {
		return decision
	}
	if decision.StaleStatistics {
		decision.RejectedAlternatives = []string{"join_key_collection(unknown_external_cost)"}
		return decision
	}
	decision.KeyPushdownAccepted = true
	return decision
}
