// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"errors"
	"fmt"
	"sync"
)

// CatalogProfile contains server-side Catalog connection settings. It is
// intentionally separate from SQL text and table metadata.
type CatalogProfile struct {
	Name      string
	Endpoint  string
	Warehouse string
}

// CredentialProfile contains server-side credentials. Secret is never copied
// into SQL, TableInfo, plans, or ordinary diagnostics.
type CredentialProfile struct {
	Name   string
	Secret string
}

var (
	profileMu          sync.RWMutex
	catalogProfiles    = make(map[string]CatalogProfile)
	credentialProfiles = make(map[string]CredentialProfile)
)

var (
	ErrCatalogProfileNotFound    = errors.New("catalog profile not found")
	ErrCredentialProfileNotFound = errors.New("credential profile not found")
)

// RegisterCatalogProfile installs or replaces a server-side Catalog profile.
func RegisterCatalogProfile(profile CatalogProfile) error {
	if profile.Name == "" {
		return errors.New("catalog profile name is required")
	}
	profileMu.Lock()
	catalogProfiles[profile.Name] = profile
	profileMu.Unlock()
	return nil
}

// RegisterCredentialProfile installs or replaces a server-side credential
// profile. Callers should not log the Secret field.
func RegisterCredentialProfile(profile CredentialProfile) error {
	if profile.Name == "" {
		return errors.New("credential profile name is required")
	}
	profileMu.Lock()
	credentialProfiles[profile.Name] = profile
	profileMu.Unlock()
	return nil
}

// ResolveCatalogProfile resolves a profile by its server-side name.
func ResolveCatalogProfile(name string) (CatalogProfile, error) {
	profileMu.RLock()
	profile, ok := catalogProfiles[name]
	profileMu.RUnlock()
	if !ok {
		return CatalogProfile{}, fmt.Errorf("%w: %s", ErrCatalogProfileNotFound, name)
	}
	return profile, nil
}

// ResolveCredentialProfile resolves a profile by name without exposing it in
// any SQL-facing object.
func ResolveCredentialProfile(name string) (CredentialProfile, error) {
	profileMu.RLock()
	profile, ok := credentialProfiles[name]
	profileMu.RUnlock()
	if !ok {
		return CredentialProfile{}, fmt.Errorf("%w: %s", ErrCredentialProfileNotFound, name)
	}
	return profile, nil
}

// ValidateRegistration resolves the named profiles referenced by an External
// Table. Empty references preserve the mock-provider vertical slice from Issue
// #4; configured registrations must provide every identity/profile field.
func ValidateRegistration(connector, catalogProfile, namespace, tableName, credentialProfile string) error {
	if connector == "" && catalogProfile == "" && namespace == "" && tableName == "" && credentialProfile == "" {
		return nil
	}
	if connector == "" || catalogProfile == "" || namespace == "" || tableName == "" || credentialProfile == "" {
		return errors.New("external registration requires connector, catalog_profile, namespace, table, and credential_profile")
	}
	if _, err := ResolveCatalogProfile(catalogProfile); err != nil {
		return err
	}
	if _, err := ResolveCredentialProfile(credentialProfile); err != nil {
		return err
	}
	return nil
}
