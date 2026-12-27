package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
)

func TestExternalReaderDiagnosticsAreRedacted(t *testing.T) {
	reader := newExternalTableReaderExec(variable.NewSessionVars(nil), expression.NewSchema(), 1, &model.TableInfo{ID: 1}, nil, 0)
	snapshot := reader.DiagnosticSnapshot()
	require.NotContains(t, snapshot.String(), "credential")
	require.NotContains(t, snapshot.String(), "endpoint")
	require.NotContains(t, snapshot.String(), "sql")
	_ = external.DiagnosticSnapshot{}
}
