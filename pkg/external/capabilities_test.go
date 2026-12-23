// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/stretchr/testify/require"
)

func TestCapabilityNegotiationLeavesUnsupportedFilterResidual(t *testing.T) {
	negotiated := external.Negotiate(
		external.CapabilitySet{Bits: external.CapabilityProjection | external.CapabilityLimit},
		external.PushdownRequest{Projection: []int{1}, Filter: "id = 1", Limit: 10},
	)
	require.Equal(t, []int{1}, negotiated.Projection)
	require.Equal(t, int64(10), negotiated.Limit)
	require.Equal(t, "", negotiated.Filter)
	require.Equal(t, "id = 1", negotiated.ResidualFilter)
}
