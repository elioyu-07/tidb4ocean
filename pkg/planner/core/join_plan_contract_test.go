//go:build intest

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

package core_test

import (
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestHashJoinHintPlanEquivalence(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table join_left (id int primary key, weight int, key(id))")
	tk.MustExec("create table join_right (id int primary key, payload int, key(id))")
	tk.MustExec("insert into join_left values (1, 10), (2, 20), (4, 40)")
	tk.MustExec("insert into join_right values (1, 100), (2, 200), (3, 300), (4, 400)")

	query := "select l.id, l.weight + r.payload from join_left l join join_right r on l.id = r.id order by l.id"
	defaultRows := tk.MustQuery(query).Rows()
	hashRows := tk.MustQuery("select /*+ HASH_JOIN(l, r) */ l.id, l.weight + r.payload from join_left l join join_right r on l.id = r.id order by l.id").Rows()
	indexRows := tk.MustQuery("select /*+ INL_JOIN(l, r) */ l.id, l.weight + r.payload from join_left l join join_right r on l.id = r.id order by l.id").Rows()
	require.Equal(t, defaultRows, hashRows)
	require.Equal(t, defaultRows, indexRows)

	plan := tk.MustQuery("explain select /*+ HASH_JOIN(l, r) */ l.id, l.weight + r.payload from join_left l join join_right r on l.id = r.id").Rows()
	planText := make([]string, 0, len(plan))
	for _, row := range plan {
		for _, value := range row {
			planText = append(planText, value.(string))
		}
	}
	require.Contains(t, strings.Join(planText, "\n"), "HashJoin")
	indexPlan := tk.MustQuery("explain select /*+ INL_JOIN(l, r) */ l.id, l.weight + r.payload from join_left l join join_right r on l.id = r.id").Rows()
	indexPlanText := make([]string, 0, len(indexPlan))
	for _, row := range indexPlan {
		for _, value := range row {
			indexPlanText = append(indexPlanText, value.(string))
		}
	}
	require.Contains(t, strings.Join(indexPlanText, "\n"), "IndexJoin")
}
