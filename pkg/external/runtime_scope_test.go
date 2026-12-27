package external

import (
	"context"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

type runtimeScopeProvider struct{ marker int }

func (runtimeScopeProvider) NewReader(context.Context, *model.TableInfo) (BatchReader, error) {
	return nil, nil
}

func TestExternalRuntimeScopesIsolateProviders(t *testing.T) {
	runtime := NewExternalRuntime(ExternalRuntimeOptions{})
	left := runtime.NewSessionScope("left")
	right := runtime.NewSessionScope("right")
	leftProvider := runtimeScopeProvider{marker: 1}
	rightProvider := runtimeScopeProvider{marker: 2}
	require.NoError(t, left.RegisterProvider(7, leftProvider))
	require.NoError(t, right.RegisterProvider(7, rightProvider))
	gotLeft, ok := left.Provider(7)
	require.True(t, ok)
	gotRight, ok := right.Provider(7)
	require.True(t, ok)
	require.Equal(t, 1, gotLeft.(runtimeScopeProvider).marker)
	require.Equal(t, 2, gotRight.(runtimeScopeProvider).marker)
}

func TestExternalRuntimeChildScopeCannotOutliveParent(t *testing.T) {
	runtime := NewExternalRuntime(ExternalRuntimeOptions{})
	session := runtime.NewSessionScope("session")
	statement := session.NewStatementScope(context.Background())
	require.NoError(t, statement.Close())
	require.ErrorIs(t, statement.Err(), ErrRuntimeScopeClosed)
	require.NoError(t, session.Close())
	require.ErrorIs(t, session.Err(), ErrRuntimeScopeClosed)
}

func TestResolveProviderUsesExplicitSessionScope(t *testing.T) {
	runtime := NewExternalRuntime(ExternalRuntimeOptions{})
	session := runtime.NewSessionScope("alice")
	provider := runtimeScopeProvider{marker: 9}
	require.NoError(t, session.RegisterProvider(99, provider))
	ctx := WithExternalSessionScope(context.Background(), session)
	got, err := resolveProvider(ctx, &model.TableInfo{ID: 99, ExternalConnector: "iceberg-rest"})
	require.NoError(t, err)
	require.Equal(t, 9, got.(runtimeScopeProvider).marker)
}

func TestExternalRuntimeScopesIsolateInterleavedStatements(t *testing.T) {
	runtime := NewExternalRuntime(ExternalRuntimeOptions{})
	scopes := make([]*ExternalSessionScope, 4)
	for i := range scopes {
		scopes[i] = runtime.NewSessionScope(string(rune('a' + i)))
		require.NoError(t, scopes[i].RegisterProvider(1, runtimeScopeProvider{marker: i}))
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		scope := scopes[i%len(scopes)]
		want := i % len(scopes)
		wg.Add(1)
		go func() {
			defer wg.Done()
			provider, ok := scope.Provider(1)
			if !ok || provider.(runtimeScopeProvider).marker != want {
				t.Errorf("scope leak: got provider=%v ok=%v want=%d", provider, ok, want)
			}
		}()
	}
	wg.Wait()
}
