// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package scan owns the connector-neutral bounded External Scan contract.
package scan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

const CurrentContractVersion = 1

var (
	ErrInvalidSplit           = errors.New("invalid external scan split")
	ErrUnsupportedVersion     = errors.New("unsupported external scan contract version")
	ErrUnsupportedRange       = errors.New("unsupported external scan range")
	ErrSnapshotMismatch       = errors.New("external scan snapshot mismatch")
	ErrIdentityMismatch       = errors.New("external scan identity mismatch")
	ErrSchemaMismatch         = errors.New("external scan schema mismatch")
	ErrInvalidStateTransition = errors.New("invalid external scan controller state transition")
)

// SourceIdentity is the stable Catalog identity of one external table. It never
// carries endpoints, access tokens or raw credential values.
type SourceIdentity struct {
	CatalogUUID string   `json:"catalog_uuid"`
	Namespace   []string `json:"namespace"`
	Table       string   `json:"table"`
}

func (s SourceIdentity) Validate() error {
	if s.CatalogUUID == "" || len(s.Namespace) == 0 || s.Table == "" {
		return fmt.Errorf("%w: source identity is incomplete", ErrInvalidSplit)
	}
	for _, segment := range s.Namespace {
		if segment == "" {
			return fmt.Errorf("%w: namespace contains empty segment", ErrInvalidSplit)
		}
	}
	return nil
}

// SplitRange is intentionally range-shaped. V1 executes only FileRange; the
// other variants reserve the contract for future row-group/byte splitting.
type SplitRange interface {
	Kind() string
	validate() error
}

type FileRange struct {
	Path string `json:"path"`
}

func (r FileRange) Kind() string { return "file" }
func (r FileRange) validate() error {
	if r.Path == "" {
		return fmt.Errorf("%w: file path is empty", ErrInvalidSplit)
	}
	return nil
}

type RowGroupRange struct {
	Path     string `json:"path"`
	RowGroup int    `json:"row_group"`
}

func (r RowGroupRange) Kind() string { return "row_group" }
func (r RowGroupRange) validate() error {
	if r.Path == "" || r.RowGroup < 0 {
		return fmt.Errorf("%w: invalid row-group range", ErrInvalidSplit)
	}
	return nil
}

type ByteRange struct {
	Path  string `json:"path"`
	Start int64  `json:"start"`
	End   int64  `json:"end"`
}

func (r ByteRange) Kind() string { return "byte_range" }
func (r ByteRange) validate() error {
	if r.Path == "" || r.Start < 0 || r.End <= r.Start {
		return fmt.Errorf("%w: invalid byte range", ErrInvalidSplit)
	}
	return nil
}

// ScanSplit is one retryable, connector-neutral unit tied to one Snapshot.
type ScanSplit struct {
	ContractVersion   int            `json:"contract_version"`
	SplitID           string         `json:"split_id"`
	SourceIdentity    SourceIdentity `json:"source_identity"`
	VirtualObjectID   int64          `json:"virtual_object_id"`
	SchemaID          int            `json:"schema_id,omitempty"`
	PartitionSpecID   int            `json:"partition_spec_id,omitempty"`
	SchemaFingerprint string         `json:"schema_fingerprint"`
	SnapshotID        string         `json:"snapshot_id"`
	ManifestList      string         `json:"manifest_list"`
	Range             SplitRange     `json:"-"`
	AuthorizationRef  string         `json:"authorization_ref"`
	ResultOwner       string         `json:"result_owner"`
}

func (s ScanSplit) Validate() error {
	if s.ContractVersion != CurrentContractVersion {
		return fmt.Errorf("%w: got %d, want %d", ErrUnsupportedVersion, s.ContractVersion, CurrentContractVersion)
	}
	if s.SplitID == "" || s.VirtualObjectID <= 0 || s.SchemaFingerprint == "" || s.SnapshotID == "" || s.ManifestList == "" || s.AuthorizationRef == "" || s.ResultOwner == "" {
		return fmt.Errorf("%w: required split field is empty", ErrInvalidSplit)
	}
	if err := s.SourceIdentity.Validate(); err != nil {
		return err
	}
	if s.Range == nil {
		return fmt.Errorf("%w: range is missing", ErrInvalidSplit)
	}
	if err := s.Range.validate(); err != nil {
		return err
	}
	return nil
}

func (s ScanSplit) ValidateForV1() error {
	if err := s.Validate(); err != nil {
		return err
	}
	if s.Range.Kind() != "file" {
		return fmt.Errorf("%w: V1 supports file ranges only, got %s", ErrUnsupportedRange, s.Range.Kind())
	}
	return nil
}

// MarshalJSON encodes the typed range with an explicit kind so future range
// variants cannot be silently decoded as a file.
func (s ScanSplit) MarshalJSON() ([]byte, error) {
	type wire struct {
		ContractVersion   int            `json:"contract_version"`
		SplitID           string         `json:"split_id"`
		SourceIdentity    SourceIdentity `json:"source_identity"`
		VirtualObjectID   int64          `json:"virtual_object_id"`
		SchemaID          int            `json:"schema_id,omitempty"`
		PartitionSpecID   int            `json:"partition_spec_id,omitempty"`
		SchemaFingerprint string         `json:"schema_fingerprint"`
		SnapshotID        string         `json:"snapshot_id"`
		ManifestList      string         `json:"manifest_list"`
		RangeKind         string         `json:"range_kind"`
		Range             any            `json:"range"`
		AuthorizationRef  string         `json:"authorization_ref"`
		ResultOwner       string         `json:"result_owner"`
	}
	return json.Marshal(wire{ContractVersion: s.ContractVersion, SplitID: s.SplitID, SourceIdentity: s.SourceIdentity,
		VirtualObjectID: s.VirtualObjectID, SchemaID: s.SchemaID, PartitionSpecID: s.PartitionSpecID, SchemaFingerprint: s.SchemaFingerprint, SnapshotID: s.SnapshotID,
		ManifestList: s.ManifestList, RangeKind: s.Range.Kind(), Range: s.Range,
		AuthorizationRef: s.AuthorizationRef, ResultOwner: s.ResultOwner})
}

func (s *ScanSplit) UnmarshalJSON(data []byte) error {
	type wire struct {
		ContractVersion   int             `json:"contract_version"`
		SplitID           string          `json:"split_id"`
		SourceIdentity    SourceIdentity  `json:"source_identity"`
		VirtualObjectID   int64           `json:"virtual_object_id"`
		SchemaID          int             `json:"schema_id,omitempty"`
		PartitionSpecID   int             `json:"partition_spec_id,omitempty"`
		SchemaFingerprint string          `json:"schema_fingerprint"`
		SnapshotID        string          `json:"snapshot_id"`
		ManifestList      string          `json:"manifest_list"`
		RangeKind         string          `json:"range_kind"`
		Range             json.RawMessage `json:"range"`
		AuthorizationRef  string          `json:"authorization_ref"`
		ResultOwner       string          `json:"result_owner"`
	}
	var value wire
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	var splitRange SplitRange
	switch value.RangeKind {
	case "file":
		var r FileRange
		if err := json.Unmarshal(value.Range, &r); err != nil {
			return err
		}
		splitRange = r
	case "row_group":
		var r RowGroupRange
		if err := json.Unmarshal(value.Range, &r); err != nil {
			return err
		}
		splitRange = r
	case "byte_range":
		var r ByteRange
		if err := json.Unmarshal(value.Range, &r); err != nil {
			return err
		}
		splitRange = r
	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedRange, value.RangeKind)
	}
	*s = ScanSplit{ContractVersion: value.ContractVersion, SplitID: value.SplitID,
		SourceIdentity: value.SourceIdentity, VirtualObjectID: value.VirtualObjectID,
		SchemaID: value.SchemaID, PartitionSpecID: value.PartitionSpecID,
		SchemaFingerprint: value.SchemaFingerprint, SnapshotID: value.SnapshotID,
		ManifestList: value.ManifestList, Range: splitRange,
		AuthorizationRef: value.AuthorizationRef, ResultOwner: value.ResultOwner}
	return nil
}

// PinnedSnapshotContext is immutable statement-level metadata shared by splits.
type PinnedSnapshotContext struct {
	SourceIdentity  SourceIdentity `json:"source_identity"`
	VirtualObjectID int64          `json:"virtual_object_id"`
	// SchemaID and PartitionSpecID are optional compatibility fields for V1
	// callers.  When present they pin the Iceberg schema/spec used to produce
	// file statistics; they are compared on every split and filter install.
	SchemaID          int    `json:"schema_id,omitempty"`
	PartitionSpecID   int    `json:"partition_spec_id,omitempty"`
	SchemaFingerprint string `json:"schema_fingerprint"`
	SnapshotID        string `json:"snapshot_id"`
	ManifestList      string `json:"manifest_list"`
}

func (c PinnedSnapshotContext) Validate() error {
	if err := c.SourceIdentity.Validate(); err != nil {
		return err
	}
	if c.VirtualObjectID <= 0 || c.SchemaFingerprint == "" || c.SnapshotID == "" || c.ManifestList == "" {
		return fmt.Errorf("%w: pinned context is incomplete", ErrInvalidSplit)
	}
	return nil
}

func (c PinnedSnapshotContext) ValidateSplit(s ScanSplit) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if err := s.Validate(); err != nil {
		return err
	}
	if s.SourceIdentity.CatalogUUID != c.SourceIdentity.CatalogUUID || s.SourceIdentity.Table != c.SourceIdentity.Table || len(s.SourceIdentity.Namespace) != len(c.SourceIdentity.Namespace) {
		return ErrIdentityMismatch
	}
	for i := range c.SourceIdentity.Namespace {
		if s.SourceIdentity.Namespace[i] != c.SourceIdentity.Namespace[i] {
			return ErrIdentityMismatch
		}
	}
	if s.VirtualObjectID != c.VirtualObjectID {
		return ErrIdentityMismatch
	}
	if s.SchemaFingerprint != c.SchemaFingerprint {
		return ErrSchemaMismatch
	}
	if c.SchemaID != 0 && s.SchemaID != c.SchemaID {
		return ErrSchemaMismatch
	}
	if c.PartitionSpecID != 0 && s.PartitionSpecID != c.PartitionSpecID {
		return ErrIdentityMismatch
	}
	if s.SnapshotID != c.SnapshotID || s.ManifestList != c.ManifestList {
		return ErrSnapshotMismatch
	}
	return nil
}

// ExternalBatch is bounded data owned by one split until delivered.
type ExternalBatch struct {
	SplitID    string
	SnapshotID string
	Rows       any
	Bytes      int64
}

type State string

const (
	StatePlanned   State = "planned"
	StateRunning   State = "running"
	StateDraining  State = "draining"
	StateSucceeded State = "succeeded"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
)

// Controller is the minimal lifecycle seam used by foundational tests. The
// scheduling and delivery implementation is added in the US1 slice.
type Controller struct {
	mu    sync.Mutex
	state State
	err   error
}

func NewController(_ any) *Controller { return &Controller{state: StatePlanned} }
func (c *Controller) State() State    { c.mu.Lock(); defer c.mu.Unlock(); return c.state }
func (c *Controller) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != StatePlanned {
		return fmt.Errorf("%w: %s -> running", ErrInvalidStateTransition, c.state)
	}
	c.state = StateRunning
	return nil
}
func (c *Controller) Drain() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != StateRunning {
		return fmt.Errorf("%w: %s -> draining", ErrInvalidStateTransition, c.state)
	}
	c.state = StateDraining
	return nil
}
func (c *Controller) Succeed() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != StateRunning && c.state != StateDraining {
		return fmt.Errorf("%w: %s -> succeeded", ErrInvalidStateTransition, c.state)
	}
	c.state = StateSucceeded
	return nil
}
func (c *Controller) Fail(err error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StateSucceeded || c.state == StateFailed || c.state == StateCancelled {
		return fmt.Errorf("%w: terminal state %s", ErrInvalidStateTransition, c.state)
	}
	c.state, c.err = StateFailed, err
	return nil
}
func (c *Controller) Cancel(err error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StateSucceeded || c.state == StateFailed || c.state == StateCancelled {
		return fmt.Errorf("%w: terminal state %s", ErrInvalidStateTransition, c.state)
	}
	c.state, c.err = StateCancelled, err
	return nil
}
func (c *Controller) Err() error { c.mu.Lock(); defer c.mu.Unlock(); return c.err }

func contextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
