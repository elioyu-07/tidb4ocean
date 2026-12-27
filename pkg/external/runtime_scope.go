package external

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

var ErrRuntimeScopeClosed = errors.New("external runtime scope is closed")

// ExternalRuntimeOptions supplies server-owned dependencies. Optional values
// are intentionally nil-safe so native-only deployments need no connector.
type ExternalRuntimeOptions struct {
	CatalogRegistry CatalogRegistry
	Policy          ExternalPlanPolicy
}

// ExternalRuntime owns mutable connector state for one server/runtime. Session
// and statement scopes never share mutable provider maps implicitly.
type ExternalRuntime struct {
	mu               sync.RWMutex
	catalogRegistry  CatalogRegistry
	policy           ExternalPlanPolicy
	providers        map[int64]TableProvider
	connectorFactory map[string]ConnectorFactory
	closed           bool
}

func NewExternalRuntime(options ExternalRuntimeOptions) *ExternalRuntime {
	policy := options.Policy
	if policy == nil {
		policy = NoopExternalPlanPolicy{}
	}
	return &ExternalRuntime{
		catalogRegistry:  options.CatalogRegistry,
		policy:           policy,
		providers:        make(map[int64]TableProvider),
		connectorFactory: make(map[string]ConnectorFactory),
	}
}

func (r *ExternalRuntime) RegisterProvider(tableID int64, provider TableProvider) error {
	if err := r.Err(); err != nil {
		return err
	}
	if tableID <= 0 || provider == nil {
		return errors.New("invalid runtime provider")
	}
	r.mu.Lock()
	r.providers[tableID] = provider
	r.mu.Unlock()
	return nil
}

func (r *ExternalRuntime) UnregisterProvider(tableID int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.providers != nil {
		delete(r.providers, tableID)
	}
	r.mu.Unlock()
}

func (r *ExternalRuntime) Provider(tableID int64) (TableProvider, bool) {
	if r == nil || r.Err() != nil {
		return nil, false
	}
	r.mu.RLock()
	provider, ok := r.providers[tableID]
	r.mu.RUnlock()
	return provider, ok
}

func (r *ExternalRuntime) Connector(name string) (ConnectorFactory, bool) {
	if r == nil || r.Err() != nil {
		return nil, false
	}
	r.mu.RLock()
	factory, ok := r.connectorFactory[normalizeConnectorName(name)]
	r.mu.RUnlock()
	return factory, ok
}

func (r *ExternalRuntime) RegisterConnector(name string, factory ConnectorFactory) error {
	if err := r.Err(); err != nil {
		return err
	}
	name = normalizeConnectorName(name)
	if name == "" || factory == nil {
		return errors.New("invalid runtime connector factory")
	}
	r.mu.Lock()
	r.connectorFactory[name] = factory
	r.mu.Unlock()
	return nil
}

func (r *ExternalRuntime) UnregisterConnector(name string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.connectorFactory != nil {
		delete(r.connectorFactory, normalizeConnectorName(name))
	}
	r.mu.Unlock()
}

func (r *ExternalRuntime) NewSessionScope(principal string) *ExternalSessionScope {
	return &ExternalSessionScope{runtime: r, principal: principal, providers: make(map[int64]TableProvider), factories: make(map[string]ConnectorFactory)}
}

func (r *ExternalRuntime) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.closed = true
	r.providers = nil
	r.connectorFactory = nil
	r.mu.Unlock()
	return nil
}

func (r *ExternalRuntime) Err() error {
	if r == nil {
		return ErrRuntimeScopeClosed
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrRuntimeScopeClosed
	}
	return nil
}

var defaultExternalRuntime = NewExternalRuntime(ExternalRuntimeOptions{})

// DefaultExternalRuntime is the compatibility owner for legacy process-level
// registration APIs. New production code should inject an explicit runtime.
func DefaultExternalRuntime() *ExternalRuntime { return defaultExternalRuntime }

// ExternalSessionScope isolates session-owned providers and connector factory
// overrides while inheriting immutable server policy and catalog ownership.
type ExternalSessionScope struct {
	runtime   *ExternalRuntime
	principal string
	mu        sync.RWMutex
	providers map[int64]TableProvider
	factories map[string]ConnectorFactory
	closed    bool
}

func (s *ExternalSessionScope) RegisterProvider(tableID int64, provider TableProvider) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if tableID <= 0 || provider == nil {
		return errors.New("invalid session provider")
	}
	s.mu.Lock()
	s.providers[tableID] = provider
	s.mu.Unlock()
	return nil
}

func (s *ExternalSessionScope) Provider(tableID int64) (TableProvider, bool) {
	if s == nil || s.ensureOpen() != nil {
		return nil, false
	}
	s.mu.RLock()
	provider, ok := s.providers[tableID]
	s.mu.RUnlock()
	if ok {
		return provider, true
	}
	if s.runtime == nil || s.runtime.Err() != nil {
		return nil, false
	}
	s.runtime.mu.RLock()
	provider, ok = s.runtime.providers[tableID]
	s.runtime.mu.RUnlock()
	return provider, ok
}

func (s *ExternalSessionScope) NewStatementScope(ctx context.Context) *ExternalStatementScope {
	if ctx == nil {
		ctx = context.Background()
	}
	return &ExternalStatementScope{session: s, ctx: ctx}
}

func (s *ExternalSessionScope) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.providers = nil
	s.factories = nil
	s.mu.Unlock()
	return nil
}

func (s *ExternalSessionScope) Err() error {
	if s == nil {
		return ErrRuntimeScopeClosed
	}
	if s.ensureOpen() != nil {
		return ErrRuntimeScopeClosed
	}
	return nil
}

func (s *ExternalSessionScope) ensureOpen() error {
	if s == nil {
		return ErrRuntimeScopeClosed
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed || s.runtime == nil || s.runtime.Err() != nil {
		return ErrRuntimeScopeClosed
	}
	return nil
}

// ExternalStatementScope is the statement owner for pinned context, budgets,
// and diagnostics. It does not mutate the parent session scope.
type ExternalStatementScope struct {
	session *ExternalSessionScope
	ctx     context.Context
	mu      sync.RWMutex
	closed  bool
}

func (s *ExternalStatementScope) Context() context.Context {
	if s == nil {
		return context.Background()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ctx
}

func (s *ExternalStatementScope) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.ctx = context.Background()
	s.mu.Unlock()
	return nil
}

func (s *ExternalStatementScope) Err() error {
	if s == nil {
		return ErrRuntimeScopeClosed
	}
	s.mu.RLock()
	closed := s.closed
	ctx := s.ctx
	s.mu.RUnlock()
	if closed {
		return ErrRuntimeScopeClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s.session == nil {
		return ErrRuntimeScopeClosed
	}
	return s.session.Err()
}

func normalizeConnectorName(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

// RegisterConnector installs a session-scoped factory without touching the
// process compatibility registry.
func (s *ExternalSessionScope) RegisterConnector(name string, factory ConnectorFactory) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	name = normalizeConnectorName(name)
	if name == "" || factory == nil {
		return errors.New("invalid session connector factory")
	}
	s.mu.Lock()
	s.factories[name] = factory
	s.mu.Unlock()
	return nil
}

func (s *ExternalSessionScope) Connector(name string) (ConnectorFactory, bool) {
	if s == nil || s.ensureOpen() != nil {
		return nil, false
	}
	s.mu.RLock()
	factory, ok := s.factories[normalizeConnectorName(name)]
	s.mu.RUnlock()
	if ok {
		return factory, true
	}
	if s.runtime == nil || s.runtime.Err() != nil {
		return nil, false
	}
	s.runtime.mu.RLock()
	factory, ok = s.runtime.connectorFactory[normalizeConnectorName(name)]
	s.runtime.mu.RUnlock()
	return factory, ok
}

func (s *ExternalSessionScope) RegisterRuntimeProvider(tableID int64, provider TableProvider) error {
	if s == nil || s.runtime == nil {
		return ErrRuntimeScopeClosed
	}
	if err := s.runtime.Err(); err != nil {
		return err
	}
	if tableID <= 0 || provider == nil {
		return errors.New("invalid runtime provider")
	}
	s.runtime.mu.Lock()
	s.runtime.providers[tableID] = provider
	s.runtime.mu.Unlock()
	return nil
}

type ExternalSessionScopeKey struct{}

func (ExternalSessionScopeKey) String() string { return "external.session_runtime_scope" }

type externalSessionScopeContextKey struct{}

// WithExternalSessionScope attaches an explicit session owner to a statement
// context. Provider lookup consumes this before consulting compatibility globals.
func SetExternalSessionScope(ctx interface{ SetValue(fmt.Stringer, any) }, scope *ExternalSessionScope) {
	if ctx != nil && scope != nil {
		ctx.SetValue(ExternalSessionScopeKey{}, scope)
	}
}

func ExternalSessionScopeFromValueContext(ctx interface{ Value(fmt.Stringer) any }) (*ExternalSessionScope, bool) {
	if ctx == nil {
		return nil, false
	}
	scope, ok := ctx.Value(ExternalSessionScopeKey{}).(*ExternalSessionScope)
	return scope, ok && scope != nil && scope.Err() == nil
}

func WithExternalSessionScope(ctx context.Context, scope *ExternalSessionScope) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if scope == nil {
		return ctx
	}
	return context.WithValue(ctx, externalSessionScopeContextKey{}, scope)
}

func ExternalSessionScopeFromContext(ctx context.Context) (*ExternalSessionScope, bool) {
	if ctx == nil {
		return nil, false
	}
	scope, ok := ctx.Value(externalSessionScopeContextKey{}).(*ExternalSessionScope)
	return scope, ok && scope != nil && scope.Err() == nil
}
