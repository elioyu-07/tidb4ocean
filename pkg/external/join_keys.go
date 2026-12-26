// Copyright 2026 TiDB for Lake contributors.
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

package external

import (
	"fmt"
	"math"

	"github.com/pingcap/tidb/pkg/external/scan"
	"github.com/pingcap/tidb/pkg/types"
)

// NewJoinKeySetFromDatums extracts the initial integer join-key subset from a
// build-side row vector. NULL values are counted but never serialized because
// SQL inner-join equality does not match NULL. Unsupported key types fail
// closed so callers can execute the ordinary join path.
func NewJoinKeySetFromDatums(values []types.Datum, snapshotContext *scan.PinnedSnapshotContext) (JoinKeySet, error) {
	keys := make([]int64, 0, len(values))
	nullCount := 0
	for _, value := range values {
		if value.IsNull() {
			nullCount++
			continue
		}
		switch value.Kind() {
		case types.KindInt64:
			keys = append(keys, value.GetInt64())
		case types.KindUint64:
			unsigned := value.GetUint64()
			if unsigned > math.MaxInt64 {
				return JoinKeySet{}, fmt.Errorf("join key uint64 exceeds signed integer range")
			}
			keys = append(keys, int64(unsigned))
		default:
			return JoinKeySet{}, fmt.Errorf("unsupported join key datum kind %d", value.Kind())
		}
	}
	return NewJoinKeySet(keys, nullCount, snapshotContext), nil
}
