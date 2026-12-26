// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package core

import (
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func TestMixedJoinExplainInfo(t *testing.T) {
	native := &PhysicalTableScan{Table: &model.TableInfo{}}
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}

	hash := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	hash.SetChildren(native, external)
	require.Equal(t, ", join-method:hash, build:left, probe:right, source-metrics:external-scan, rejected-alternatives:none, stale-statistics:true",
		mixedJoinExplainInfo(&hash.basePhysicalJoin, "hash", 0))

	index := &PhysicalIndexJoin{basePhysicalJoin: basePhysicalJoin{}}
	index.SetChildren(native, external)
	require.Equal(t, ", join-method:index, build:right, probe:left, source-metrics:external-scan, rejected-alternatives:none, stale-statistics:true",
		mixedJoinExplainInfo(&index.basePhysicalJoin, "index", 1))

	nativeOnly := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	nativeOnly.SetChildren(native, &PhysicalTableScan{Table: &model.TableInfo{}})
	require.Empty(t, mixedJoinExplainInfo(&nativeOnly.basePhysicalJoin, "hash", 0))
}

func TestPhysicalPlanHasExternalScanNested(t *testing.T) {
	external := &PhysicalTableScan{Table: &model.TableInfo{IsExternal: true}}
	reader := &PhysicalTableReader{}
	reader.SetChildren(external)

	join := &PhysicalHashJoin{basePhysicalJoin: basePhysicalJoin{}}
	join.SetChildren(reader, &PhysicalTableScan{Table: &model.TableInfo{}})
	require.True(t, physicalPlanHasExternalScan(join))
}
