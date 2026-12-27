// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package session

import (
	"context"
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege"
)

// sessionCatalogAuthorizer maps Catalog Usage/External Select checks onto the
// existing TiDB privilege manager. Catalog grants are intentionally fail
// closed: until dedicated Catalog grant syntax exists, SUPER/global CREATE
// controls Catalog usage and SUPER/global SELECT controls external reads.
type sessionCatalogAuthorizer struct {
	session *session
}

func (a *sessionCatalogAuthorizer) CheckUsage(ctx context.Context, principal string, catalog external.ExternalCatalogDescriptor) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if a == nil || a.session == nil {
		return fmt.Errorf("%w: session is unavailable", external.ErrCatalogPermissionDenied)
	}
	vars := a.session.GetSessionVars()
	checker := privilege.GetPrivilegeManager(a.session)
	if vars == nil || checker == nil || vars.User == nil {
		return fmt.Errorf("%w: missing privilege context", external.ErrCatalogPermissionDenied)
	}
	if principal == "" {
		principal = vars.User.Username
	}
	if !strings.EqualFold(principal, vars.User.Username) {
		return fmt.Errorf("%w: principal mismatch", external.ErrCatalogPermissionDenied)
	}
	roles := vars.ActiveRoles
	if checker.RequestVerification(roles, "", "", "", mysql.SuperPriv) ||
		checker.RequestVerification(roles, "", "", "", mysql.CreatePriv) ||
		(catalog.Owner != "" && strings.EqualFold(catalog.Owner, principal)) {
		return nil
	}
	return fmt.Errorf("%w: usage on %s", external.ErrCatalogPermissionDenied, catalog.Name)
}

func (a *sessionCatalogAuthorizer) CheckSelect(ctx context.Context, principal string, identity external.CatalogIdentity) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if a == nil || a.session == nil {
		return fmt.Errorf("%w: session is unavailable", external.ErrCatalogPermissionDenied)
	}
	vars := a.session.GetSessionVars()
	checker := privilege.GetPrivilegeManager(a.session)
	if vars == nil || checker == nil || vars.User == nil {
		return fmt.Errorf("%w: missing privilege context", external.ErrCatalogPermissionDenied)
	}
	if principal == "" {
		principal = vars.User.Username
	}
	if !strings.EqualFold(principal, vars.User.Username) {
		return fmt.Errorf("%w: principal mismatch", external.ErrCatalogPermissionDenied)
	}
	roles := vars.ActiveRoles
	if checker.RequestVerification(roles, "", "", "", mysql.SuperPriv) ||
		checker.RequestVerification(roles, "", "", "", mysql.SelectPriv) {
		return nil
	}
	return fmt.Errorf("%w: select on %s", external.ErrCatalogPermissionDenied, identity.Table)
}

func sessionCatalogPrincipal(s *session) string {
	if s == nil || s.GetSessionVars() == nil || s.GetSessionVars().User == nil {
		return ""
	}
	return s.GetSessionVars().User.Username
}

func installCatalogRuntime(s *session) {
	if s == nil {
		return
	}
	registry, err := external.CatalogRegistryFromContext(s)
	if err != nil || registry == nil {
		return
	}
	authorizer := &sessionCatalogAuthorizer{session: s}
	runtime := external.NewExternalRuntime(external.ExternalRuntimeOptions{CatalogRegistry: registry})
	external.SetExternalSessionScope(s, runtime.NewSessionScope(sessionCatalogPrincipal(s)))
	external.SetCatalogAuthorizationBinding(s, external.CatalogAuthorizationBinding{
		Principal:  func() string { return sessionCatalogPrincipal(s) },
		Authorizer: func() external.CatalogAuthorizer { return authorizer },
	})
	external.InstallCatalogRuntime(s, external.CatalogRuntimeContext{
		Registry:   registry,
		Authorizer: authorizer,
		Principal:  func() string { return sessionCatalogPrincipal(s) },
		Session:    func() external.CatalogSession { return external.CatalogSessionFromContext(s) },
	})
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
