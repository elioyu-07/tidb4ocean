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

package hashjoin

import (
	"testing"
)

type mixedJoinFixtureVariant string

const (
	mixedJoinFixtureBase      mixedJoinFixtureVariant = "base"
	mixedJoinFixtureNull      mixedJoinFixtureVariant = "null"
	mixedJoinFixtureDuplicate mixedJoinFixtureVariant = "duplicate"
	mixedJoinFixtureEmpty     mixedJoinFixtureVariant = "empty"
	mixedJoinFixtureSkewed    mixedJoinFixtureVariant = "skewed"
	mixedJoinFixtureOversized mixedJoinFixtureVariant = "oversized"
)

type mixedJoinFixtureRow struct {
	id     *int64
	group  int64
	weight int64
}

// mixedJoinFixtureRows returns deterministic dimension-side rows used by the
// mixed TiKV + external join tests. Variants deliberately exercise the
// correctness and budget boundaries from the feature spec without depending on
// random data or an external catalog.
func mixedJoinFixtureRows(variant mixedJoinFixtureVariant) []mixedJoinFixtureRow {
	base := make([]mixedJoinFixtureRow, 10)
	for i := range base {
		id := int64(i + 1)
		base[i] = mixedJoinFixtureRow{id: &id, group: int64(i % 3), weight: int64(i + 2)}
	}
	switch variant {
	case mixedJoinFixtureBase:
		return base
	case mixedJoinFixtureNull:
		return append(base, mixedJoinFixtureRow{group: 99, weight: 1})
	case mixedJoinFixtureDuplicate:
		return append(base, base[0], base[0], base[3])
	case mixedJoinFixtureEmpty:
		return nil
	case mixedJoinFixtureSkewed:
		rows := make([]mixedJoinFixtureRow, 0, 100)
		for i := 0; i < 100; i++ {
			id := int64(1)
			rows = append(rows, mixedJoinFixtureRow{id: &id, group: 0, weight: 1})
		}
		return rows
	case mixedJoinFixtureOversized:
		rows := make([]mixedJoinFixtureRow, 0, 50_001)
		for i := 0; i < 50_001; i++ {
			id := int64(i + 1)
			rows = append(rows, mixedJoinFixtureRow{id: &id, group: int64(i % 7), weight: 1})
		}
		return rows
	default:
		return nil
	}
}

func TestMixedJoinFixtureVariants(t *testing.T) {
	if got := mixedJoinFixtureRows(mixedJoinFixtureEmpty); len(got) != 0 {
		t.Fatalf("empty fixture returned %d rows", len(got))
	}
	if got := mixedJoinFixtureRows(mixedJoinFixtureNull); got[len(got)-1].id != nil {
		t.Fatal("NULL fixture did not include a NULL join key")
	}
	if got := mixedJoinFixtureRows(mixedJoinFixtureDuplicate); len(got) != len(mixedJoinFixtureRows(mixedJoinFixtureBase))+3 {
		t.Fatalf("duplicate fixture has %d rows", len(got))
	}
	if got := mixedJoinFixtureRows(mixedJoinFixtureSkewed); len(got) != 100 {
		t.Fatalf("skewed fixture has %d rows", len(got))
	}
	if got := mixedJoinFixtureRows(mixedJoinFixtureOversized); len(got) != 50_001 {
		t.Fatalf("oversized fixture has %d rows", len(got))
	}
}
