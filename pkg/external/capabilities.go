// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

// Capability identifies an operation a Connector can execute correctly.
type Capability uint32

const (
	CapabilityProjection Capability = 1 << iota
	CapabilityFilter
	CapabilityLimit
)

// CapabilitySet is published by a Connector and consumed during planning.
type CapabilitySet struct{ Bits Capability }

func (s CapabilitySet) Supports(capability Capability) bool { return s.Bits&capability == capability }

// PushdownRequest describes operations requested by the planner.
type PushdownRequest struct {
	Projection []int
	Filter     string
	Limit      int64
}

// NegotiatedPushdown records accepted operations and residual work that TiDB
// must execute after the External Source scan.
type NegotiatedPushdown struct {
	Projection     []int
	Filter         string
	Limit          int64
	ResidualFilter string
}

// Negotiate accepts only operations declared by the Connector.
func Negotiate(capabilities CapabilitySet, request PushdownRequest) NegotiatedPushdown {
	result := NegotiatedPushdown{}
	if capabilities.Supports(CapabilityProjection) {
		result.Projection = append([]int(nil), request.Projection...)
	}
	if capabilities.Supports(CapabilityFilter) {
		result.Filter = request.Filter
	} else {
		result.ResidualFilter = request.Filter
	}
	if capabilities.Supports(CapabilityLimit) {
		result.Limit = request.Limit
	}
	return result
}
