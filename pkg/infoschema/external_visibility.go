package infoschema

import (
	"strings"

	"github.com/pingcap/tidb/pkg/external"
)

// hideLakeVirtualTable keeps native-only sessions from seeing the optional
// scan metrics surface while allowing tests/servers to enable Lake dynamically.
func hideLakeVirtualTable(schema, table string) bool {
	if external.LakeCapabilityEnabled() {
		return false
	}
	if strings.EqualFold(schema, "information_schema") &&
		strings.EqualFold(table, TableTiDBExternalScanMetrics) {
		return true
	}
	// A cluster may have been bootstrapped with Lake enabled and later started
	// with the capability disabled.  Do not let that persisted optional table
	// change the native mysql schema surface in the latter mode.
	return strings.EqualFold(schema, "mysql") &&
		strings.EqualFold(table, "tidb_external_catalog")
}
