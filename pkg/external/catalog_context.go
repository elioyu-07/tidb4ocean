// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

var (
	// ErrInvalidCatalogIdentity means that a Catalog Identity cannot be used to
	// address a remote table.
	ErrInvalidCatalogIdentity = errors.New("invalid catalog identity")
	// ErrExternalObjectContextInvalid means that a serialized or constructed
	// context is incomplete or malformed.
	ErrExternalObjectContextInvalid = errors.New("invalid external object context")
	// ErrExternalObjectContextMismatch means that the context's stable identity
	// and its derived Virtual Object ID disagree.
	ErrExternalObjectContextMismatch = errors.New("external object context identity mismatch")
)

// CatalogIdentity is the stable identity of one remote table. Namespace
// segments are kept separate so a.b and ab cannot collide during canonical
// encoding.
type CatalogIdentity struct {
	CatalogUUID string   `json:"catalog_uuid"`
	Namespace   []string `json:"namespace"`
	Table       string   `json:"table"`
}

// NewCatalogIdentity validates and copies the identity parts. Names are kept
// in their caller-provided case; case folding belongs to the Catalog resolver,
// which knows the tenant's SQL name-case mode.
func NewCatalogIdentity(catalogUUID string, namespace []string, table string) (CatalogIdentity, error) {
	identity := CatalogIdentity{
		CatalogUUID: catalogUUID,
		Namespace:   append([]string(nil), namespace...),
		Table:       table,
	}
	if err := identity.Validate(); err != nil {
		return CatalogIdentity{}, err
	}
	return identity, nil
}

// Validate checks the identity's domain invariants without normalizing it.
func (i CatalogIdentity) Validate() error {
	if i.CatalogUUID == "" || strings.ContainsRune(i.CatalogUUID, '\x00') {
		return fmt.Errorf("%w: catalog UUID is empty or contains NUL", ErrInvalidCatalogIdentity)
	}
	if len(i.Namespace) == 0 {
		return fmt.Errorf("%w: namespace is empty", ErrInvalidCatalogIdentity)
	}
	for _, segment := range i.Namespace {
		if segment == "" || strings.ContainsRune(segment, '\x00') {
			return fmt.Errorf("%w: namespace segment is empty or contains NUL", ErrInvalidCatalogIdentity)
		}
	}
	if i.Table == "" || strings.ContainsRune(i.Table, '\x00') {
		return fmt.Errorf("%w: table is empty or contains NUL", ErrInvalidCatalogIdentity)
	}
	return nil
}

// NamespaceKey is a reversible, length-prefixed representation of namespace
// segments suitable for a logical database name and cache key.
func (i CatalogIdentity) NamespaceKey() string {
	return encodeParts(i.Namespace...)
}

// DecodeNamespaceKey reverses NamespaceKey and rejects malformed encodings.
func DecodeNamespaceKey(key string) ([]string, error) {
	if key == "" {
		return nil, fmt.Errorf("%w: namespace key is empty", ErrInvalidCatalogIdentity)
	}
	parts := make([]string, 0, 1)
	for offset := 0; offset < len(key); {
		colon := strings.IndexByte(key[offset:], ':')
		if colon < 1 {
			return nil, fmt.Errorf("%w: malformed namespace key", ErrInvalidCatalogIdentity)
		}
		colon += offset
		length, err := strconv.Atoi(key[offset:colon])
		if err != nil || length < 1 {
			return nil, fmt.Errorf("%w: malformed namespace length", ErrInvalidCatalogIdentity)
		}
		start := colon + 1
		end := start + length
		if end > len(key) {
			return nil, fmt.Errorf("%w: namespace segment exceeds key", ErrInvalidCatalogIdentity)
		}
		parts = append(parts, key[start:end])
		if end == len(key) {
			break
		}
		if key[end] != '|' {
			return nil, fmt.Errorf("%w: malformed namespace separator", ErrInvalidCatalogIdentity)
		}
		offset = end + 1
	}
	return parts, nil
}

// Canonical is a versioned, length-prefixed identity encoding. It preserves
// segment boundaries and leaves room for a future encoding version.
func (i CatalogIdentity) Canonical() string {
	parts := make([]string, 0, len(i.Namespace)+4)
	parts = append(parts, "catalog-identity-v1", i.CatalogUUID, strconv.Itoa(len(i.Namespace)))
	parts = append(parts, i.Namespace...)
	parts = append(parts, i.Table)
	return encodeParts(parts...)
}

// VirtualObjectID derives a stable external ID from Catalog Identity. The
// version prefix is part of the persisted contract; collision handling belongs
// to the CatalogRegistry/materializer that allocates IDs in TiDB's external
// object range.
func (i CatalogIdentity) VirtualObjectID() string {
	digest := sha256.Sum256([]byte(i.Canonical()))
	return "ext-v1-" + hex.EncodeToString(digest[:16])
}

func encodeParts(parts ...string) string {
	encoded := make([]string, 0, len(parts))
	for _, part := range parts {
		encoded = append(encoded, strconv.Itoa(len([]byte(part)))+":"+part)
	}
	return strings.Join(encoded, "|")
}

// ExternalObjectContextInput contains pinned metadata needed to construct an
// immutable ExternalObjectContext. It deliberately has no secret field.
type ExternalObjectContextInput struct {
	CatalogName     string
	DatabaseName    string
	SchemaID        int
	PartitionSpecID int
	// SchemaColumns, SchemaFieldIDs and SchemaFieldRequired preserve the pinned
	// logical schema needed by connector adapters to map each file footer. They
	// contain no remote or credential data.
	SchemaColumns       []string
	SchemaFieldIDs      []int
	SchemaFieldRequired []bool
	SchemaFingerprint   string
	MetadataLocation    string
	SnapshotID          int64
	ManifestList        string
	Provider            string
	CredentialProfile   string
	PlannerStats        *ExternalPlannerStats
}

// ExternalObjectContext is the serializable plan payload restored by workers.
// It carries a credential reference, never a credential value or mutable cache.
type ExternalObjectContext struct {
	Identity            CatalogIdentity       `json:"identity"`
	CatalogName         string                `json:"catalog_name,omitempty"`
	VirtualObjectID     string                `json:"virtual_object_id"`
	DatabaseName        string                `json:"database_name"`
	SchemaID            int                   `json:"schema_id"`
	PartitionSpecID     int                   `json:"partition_spec_id,omitempty"`
	SchemaColumns       []string              `json:"schema_columns,omitempty"`
	SchemaFieldIDs      []int                 `json:"schema_field_ids,omitempty"`
	SchemaFieldRequired []bool                `json:"schema_field_required,omitempty"`
	SchemaFingerprint   string                `json:"schema_fingerprint"`
	MetadataLocation    string                `json:"metadata_location"`
	SnapshotID          int64                 `json:"snapshot_id"`
	ManifestList        string                `json:"manifest_list"`
	Provider            string                `json:"provider"`
	CredentialProfile   string                `json:"credential_profile,omitempty"`
	PlannerStats        *ExternalPlannerStats `json:"planner_stats,omitempty"`
}

// NewExternalObjectContext constructs and validates an immutable-by-contract
// context for one pinned table snapshot.
func NewExternalObjectContext(identity CatalogIdentity, input ExternalObjectContextInput) (ExternalObjectContext, error) {
	var plannerStats *ExternalPlannerStats
	if input.PlannerStats != nil {
		copyStats := *input.PlannerStats
		copyStats.MetricProvenance = append([]string(nil), input.PlannerStats.MetricProvenance...)
		copyStats.UnknownReasons = append([]string(nil), input.PlannerStats.UnknownReasons...)
		if err := copyStats.Validate(); err != nil {
			return ExternalObjectContext{}, fmt.Errorf("%w: planner stats: %v", ErrExternalObjectContextInvalid, err)
		}
		plannerStats = &copyStats
	}
	ctx := ExternalObjectContext{
		Identity:            identity,
		CatalogName:         input.CatalogName,
		VirtualObjectID:     identity.VirtualObjectID(),
		DatabaseName:        input.DatabaseName,
		SchemaID:            input.SchemaID,
		PartitionSpecID:     input.PartitionSpecID,
		SchemaColumns:       append([]string(nil), input.SchemaColumns...),
		SchemaFieldIDs:      append([]int(nil), input.SchemaFieldIDs...),
		SchemaFieldRequired: append([]bool(nil), input.SchemaFieldRequired...),
		SchemaFingerprint:   input.SchemaFingerprint,
		MetadataLocation:    input.MetadataLocation,
		SnapshotID:          input.SnapshotID,
		ManifestList:        input.ManifestList,
		Provider:            input.Provider,
		CredentialProfile:   input.CredentialProfile,
		PlannerStats:        plannerStats,
	}
	if err := ctx.Validate(); err != nil {
		return ExternalObjectContext{}, err
	}
	return ctx, nil
}

// Validate checks worker-safe context invariants, including identity-to-ID
// binding and the requirement that a plan carries one concrete snapshot.
func (c ExternalObjectContext) Validate() error {
	if err := c.Identity.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrExternalObjectContextInvalid, err)
	}
	if c.VirtualObjectID != c.Identity.VirtualObjectID() {
		return ErrExternalObjectContextMismatch
	}
	if c.DatabaseName == "" || c.SchemaFingerprint == "" || c.MetadataLocation == "" || c.ManifestList == "" || c.Provider == "" {
		return fmt.Errorf("%w: required pinned metadata is missing", ErrExternalObjectContextInvalid)
	}
	if c.SnapshotID <= 0 {
		return fmt.Errorf("%w: snapshot ID must be positive", ErrExternalObjectContextInvalid)
	}
	if c.PartitionSpecID < 0 {
		return fmt.Errorf("%w: partition spec ID must be non-negative", ErrExternalObjectContextInvalid)
	}
	if len(c.SchemaFieldIDs) > 0 {
		if len(c.SchemaFieldIDs) != len(c.SchemaColumns) {
			return fmt.Errorf("%w: schema field IDs do not match columns", ErrExternalObjectContextInvalid)
		}
		seen := make(map[int]struct{}, len(c.SchemaFieldIDs))
		for _, id := range c.SchemaFieldIDs {
			if id <= 0 {
				return fmt.Errorf("%w: schema field ID must be positive", ErrExternalObjectContextInvalid)
			}
			if _, ok := seen[id]; ok {
				return fmt.Errorf("%w: duplicate schema field ID %d", ErrExternalObjectContextInvalid, id)
			}
			seen[id] = struct{}{}
		}
	}
	if len(c.SchemaFieldRequired) > 0 && len(c.SchemaFieldRequired) != len(c.SchemaColumns) {
		return fmt.Errorf("%w: schema field required flags do not match columns", ErrExternalObjectContextInvalid)
	}
	if c.PlannerStats != nil {
		if err := c.PlannerStats.Validate(); err != nil {
			return fmt.Errorf("%w: planner stats: %v", ErrExternalObjectContextInvalid, err)
		}
	}
	return nil
}

// UnmarshalExternalObjectContext decodes only the known context fields and
// validates them before a worker can use the result.
func UnmarshalExternalObjectContext(data []byte) (ExternalObjectContext, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var ctx ExternalObjectContext
	if err := decoder.Decode(&ctx); err != nil {
		return ExternalObjectContext{}, fmt.Errorf("%w: %v", ErrExternalObjectContextInvalid, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return ExternalObjectContext{}, fmt.Errorf("%w: trailing JSON value", ErrExternalObjectContextInvalid)
		}
		return ExternalObjectContext{}, fmt.Errorf("%w: %v", ErrExternalObjectContextInvalid, err)
	}
	if err := ctx.Validate(); err != nil {
		return ExternalObjectContext{}, fmt.Errorf("%w: %v", ErrExternalObjectContextInvalid, err)
	}
	return ctx, nil
}
