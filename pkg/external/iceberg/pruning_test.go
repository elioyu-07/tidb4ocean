package iceberg

import (
	"testing"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
)

func TestPruningDecisionValidationRequiresPinnedMetadataProof(t *testing.T) {
	decision := PruningDecision{
		UnitID:               "file-a#row-group-0",
		Decision:             DecisionPruned,
		MetadataSource:       MetadataMinMax,
		PredicateFingerprint: "sha256:abc",
		Reason:               "max(id) < lower bound",
		SourceIdentity:       externalscan.SourceIdentity{CatalogUUID: "catalog", Namespace: []string{"analytics"}, Table: "orders"},
		SnapshotID:           "42",
		SchemaFingerprint:    "schema-1",
	}
	if err := decision.Validate(); err != nil {
		t.Fatalf("valid pruning decision rejected: %v", err)
	}
	decision.SchemaFingerprint = ""
	if err := decision.Validate(); err == nil {
		t.Fatal("missing schema binding must be rejected")
	}
}
