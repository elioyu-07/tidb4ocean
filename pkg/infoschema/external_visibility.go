package infoschema

import (
	"strings"

	"github.com/pingcap/tidb/pkg/external"
)

// hideLakeVirtualTable keeps native-only sessions from seeing the optional
// scan metrics surface while allowing tests/servers to enable Lake dynamically.
func hideLakeVirtualTable(schema, table string) bool {
	return !external.LakeCapabilityEnabled() &&
		strings.EqualFold(schema, "information_schema") &&
		strings.EqualFold(table, TableTiDBExternalScanMetrics)
}
