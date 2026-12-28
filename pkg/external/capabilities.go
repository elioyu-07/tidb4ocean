// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package external

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"unicode"

	externalscan "github.com/pingcap/tidb/pkg/external/scan"
)

// Capability identifies an operation a Connector can execute correctly.
type Capability uint32

const (
	CapabilityProjection Capability = 1 << iota
	CapabilityFilter
	CapabilityLimit
	CapabilityMetadataPruning
	// CapabilityRowCount allows a connector to answer a pure COUNT(*) from
	// statement-pinned metadata without opening data files.  The connector must
	// only advertise this when it can prove an exact count for the pinned
	// snapshot; callers fall back to a normal scan otherwise.
	CapabilityRowCount
	// CapabilityJoinKeyCollection allows a connector to apply a bounded,
	// deduplicated integer key set as a source-side collection predicate.
	CapabilityJoinKeyCollection
	// CapabilityDynamicFilterDomain allows a connector to consume the adaptive
	// exact/range domain contract. It is separate from the legacy exact-key bit
	// so connectors can opt in incrementally.
	CapabilityDynamicFilterDomain
	// Stage capabilities are independent because a connector may have a
	// manifest/split planner but no Parquet row-group adapter (or vice versa).
	CapabilityDynamicFilterSplitEnumeration
	CapabilityDynamicFilterRowGroup
)

const (
	// MaxJoinKeySetValues and MaxJoinKeySetBytes bound one collection-predicate
	// request. Exceeding either limit triggers whole-request fallback.
	MaxJoinKeySetValues = 50_000
	MaxJoinKeySetBytes  = 4 << 20
)

// JoinKeyPushdownMeetsThreshold reports whether a measured source-side
// collection predicate reduced both rows and bytes by at least half. A zero
// or negative baseline is unknown and therefore never eligible for default
// enablement.
func JoinKeyPushdownMeetsThreshold(beforeRows, beforeBytes, afterRows, afterBytes int64) bool {
	if beforeRows <= 0 || beforeBytes <= 0 || afterRows < 0 || afterBytes < 0 {
		return false
	}
	return afterRows <= beforeRows/2 && afterBytes <= beforeBytes/2
}

// FilterOperation is a connector-declared, SQL-semantics-preserving predicate
// form. The list is deliberately small; unknown expressions remain residual
// TiDB work instead of being guessed safe.
type FilterOperation string

type MetadataOperation string

const (
	MetadataPartition  MetadataOperation = "partition"
	MetadataMinMax     MetadataOperation = "minmax"
	MetadataRowGroup   MetadataOperation = "row_group"
	MetadataDictionary MetadataOperation = "dictionary"
	MetadataBloom      MetadataOperation = "bloom"
	MetadataPageIndex  MetadataOperation = "page_index"
)

const (
	FilterEqual        FilterOperation = "equal"
	FilterNotEqual     FilterOperation = "not_equal"
	FilterLess         FilterOperation = "less"
	FilterLessEqual    FilterOperation = "less_equal"
	FilterGreater      FilterOperation = "greater"
	FilterGreaterEqual FilterOperation = "greater_equal"
	FilterIsNull       FilterOperation = "is_null"
	FilterIsNotNull    FilterOperation = "is_not_null"
)

// FallbackReason classifies why a requested operation was not accepted. Values
// are safe for EXPLAIN and metrics; they never contain SQL text or credentials.
type FallbackReason string

const (
	FallbackProjectionUnsupported FallbackReason = "projection_unsupported"
	FallbackFilterUnsupported     FallbackReason = "filter_unsupported"
	// FallbackUnsupportedFilter is kept as a readable alias for callers.
	FallbackUnsupportedFilter                FallbackReason = FallbackFilterUnsupported
	FallbackPartialFilter                    FallbackReason = "filter_partial"
	FallbackLimitUnsupported                 FallbackReason = "limit_unsupported"
	FallbackRowCountUnsupported              FallbackReason = "row_count_unsupported"
	FallbackRowCountUnavailable              FallbackReason = "row_count_unavailable"
	FallbackSnapshotInvalid                  FallbackReason = "snapshot_invalid"
	FallbackJoinKeyUnsupported               FallbackReason = "join_key_collection_unsupported"
	FallbackJoinKeyTooManyKeys               FallbackReason = "join_key_collection_too_many_keys"
	FallbackJoinKeyTooManyBytes              FallbackReason = "join_key_collection_too_many_bytes"
	FallbackJoinKeyDuplicate                 FallbackReason = "join_key_collection_not_deduplicated"
	FallbackJoinKeyNull                      FallbackReason = "join_key_collection_null_key"
	FallbackJoinKeyColumn                    FallbackReason = "join_key_collection_column_missing"
	FallbackDynamicFilterRangeRows           FallbackReason = "dynamic_filter_range_rows_limit"
	FallbackDynamicFilterRangeTooBroad       FallbackReason = "dynamic_filter_range_too_broad"
	FallbackDynamicFilterTimeout             FallbackReason = "dynamic_filter_timeout"
	FallbackDynamicFilterLate                FallbackReason = "dynamic_filter_late"
	FallbackDynamicFilterUnsupported         FallbackReason = "dynamic_filter_unsupported"
	FallbackDynamicFilterSplitUnsupported    FallbackReason = "dynamic_filter_split_enumeration_unsupported"
	FallbackDynamicFilterRowGroupUnsupported FallbackReason = "dynamic_filter_row_group_unsupported"
	FallbackCancelled                        FallbackReason = "cancelled"
)

// JoinKeySet is the connector-neutral, bounded integer key vector used by
// source-side collection predicate pushdown. Values are sorted and
// deduplicated by NewJoinKeySet; NULL join keys are tracked separately because
// SQL inner-join equality does not match NULL.
type JoinKeySet struct {
	Values          []int64
	DistinctCount   int
	Bytes           int
	NullCount       int
	SnapshotContext *externalscan.PinnedSnapshotContext
}

// NewJoinKeySet constructs a deterministic key set by sorting and removing
// duplicate values. The caller supplies the number of NULL keys encountered on
// the build side; NULLs are never serialized into Values.
func NewJoinKeySet(values []int64, nullCount int, snapshotContext *externalscan.PinnedSnapshotContext) JoinKeySet {
	unique := append([]int64(nil), values...)
	sort.Slice(unique, func(i, j int) bool { return unique[i] < unique[j] })
	write := 0
	for _, value := range unique {
		if write == 0 || unique[write-1] != value {
			unique[write] = value
			write++
		}
	}
	unique = unique[:write]
	return JoinKeySet{
		Values:          unique,
		DistinctCount:   len(unique),
		Bytes:           len(unique) * 8,
		NullCount:       nullCount,
		SnapshotContext: snapshotContext,
	}
}

func (k JoinKeySet) validate() FallbackReason {
	if k.SnapshotContext == nil {
		return FallbackSnapshotInvalid
	}
	if err := k.SnapshotContext.Validate(); err != nil {
		return FallbackSnapshotInvalid
	}
	if k.NullCount < 0 {
		return FallbackJoinKeyNull
	}
	if k.DistinctCount != len(k.Values) {
		return FallbackJoinKeyDuplicate
	}
	for i := 1; i < len(k.Values); i++ {
		if k.Values[i-1] >= k.Values[i] {
			return FallbackJoinKeyDuplicate
		}
	}
	if k.DistinctCount > MaxJoinKeySetValues {
		return FallbackJoinKeyTooManyKeys
	}
	if k.Bytes > MaxJoinKeySetBytes {
		return FallbackJoinKeyTooManyBytes
	}
	return ""
}

// CapabilitySet is published by a Connector and consumed during planning.
type CapabilitySet struct {
	Bits Capability

	// FilterOperations narrows CapabilityFilter to an explicit safe subset. A
	// nil/empty list with CapabilityFilter set preserves the original V1
	// behavior: the connector claims the complete requested filter is safe.
	FilterOperations []FilterOperation
	MetadataPruning  []MetadataOperation
}

func (s CapabilitySet) Supports(capability Capability) bool {
	return s.Bits&capability == capability
}

func (s CapabilitySet) SupportsMetadataOperation(operation MetadataOperation) bool {
	if !s.Supports(CapabilityMetadataPruning) && len(s.MetadataPruning) == 0 {
		return false
	}
	for _, supported := range s.MetadataPruning {
		if supported == operation {
			return true
		}
	}
	return false
}

func (s CapabilitySet) SupportsFilterOperation(operation FilterOperation) bool {
	if !s.Supports(CapabilityFilter) {
		return false
	}
	if len(s.FilterOperations) == 0 {
		return true
	}
	for _, supported := range s.FilterOperations {
		if supported == operation {
			return true
		}
	}
	return false
}

// PushdownRequest describes operations requested by the planner. The pinned
// context is immutable statement metadata shared by Catalog resolution and the
// scan; connectors must not replace it with a fresh lookup.
type PushdownRequest struct {
	Context    context.Context
	Projection []int
	Filter     string
	Limit      int64
	// RowCount requests an exact source-side COUNT(*). It is accepted only for
	// an unfiltered scan; COUNT with predicates must retain SQL evaluation.
	RowCount      bool
	JoinKeySet    *JoinKeySet
	DynamicFilter *DynamicFilterDomain
	// JoinKeyColumn is the pinned source column receiving the collection
	// predicate. It is required because a key vector without a column binding
	// is unsafe to apply.
	JoinKeyColumn   string
	SnapshotContext *externalscan.PinnedSnapshotContext
}

// NegotiatedPushdown records accepted operations and residual work that TiDB
// must execute after the External Source scan.
type NegotiatedPushdown struct {
	// Projection/Filter/Limit retain the V1 names for compatibility and mirror
	// the accepted operation fields below.
	Projection []int
	Filter     string
	Limit      int64

	AcceptedProjection            []int
	AcceptedFilter                string
	AcceptedLimit                 int64
	LimitAccepted                 bool
	RowCountRequested             bool
	RowCountAccepted              bool
	JoinKeySetAccepted            bool
	JoinKeySet                    *JoinKeySet
	DynamicFilterAccepted         bool
	DynamicFilterDomain           *DynamicFilterDomain
	DynamicFilterSplitAccepted    bool
	DynamicFilterRowGroupAccepted bool
	JoinKeyColumn                 string
	ResidualFilter                string
	FallbackReason                FallbackReason
	FallbackReasons               []FallbackReason
	SnapshotContext               *externalscan.PinnedSnapshotContext
}

// Negotiate accepts only operations declared by the Connector. Rejected or
// partially accepted predicates remain available as a complete residual filter.
func Negotiate(capabilities CapabilitySet, request PushdownRequest) NegotiatedPushdown {
	result := NegotiatedPushdown{SnapshotContext: request.SnapshotContext}
	if request.Context != nil && request.Context.Err() != nil {
		result.addFallback(FallbackCancelled)
	}
	if request.SnapshotContext != nil {
		if err := request.SnapshotContext.Validate(); err != nil {
			result.addFallback(FallbackSnapshotInvalid)
		}
	}

	if len(request.Projection) > 0 {
		if capabilities.Supports(CapabilityProjection) {
			result.AcceptedProjection = append([]int(nil), request.Projection...)
			result.Projection = append([]int(nil), request.Projection...)
		} else {
			result.addFallback(FallbackProjectionUnsupported)
		}
	}

	accepted, residual, filterReason := negotiateFilter(capabilities, request.Filter)
	result.AcceptedFilter = accepted
	result.Filter = accepted
	result.ResidualFilter = residual
	if filterReason != "" {
		result.addFallback(filterReason)
	}

	if request.Limit > 0 {
		// A source limit is only semantics-preserving when the source also
		// accepted the complete filter. If a residual predicate remains in
		// TiDB, limiting raw source rows could return fewer than the requested
		// SQL rows after residual evaluation.
		if residual == "" && capabilities.Supports(CapabilityLimit) {
			result.AcceptedLimit = request.Limit
			result.Limit = request.Limit
			result.LimitAccepted = true
		} else {
			result.addFallback(FallbackLimitUnsupported)
		}
	}
	if request.RowCount {
		result.RowCountRequested = true
		// A metadata row count is exact only for a pure unfiltered scan.  Any
		// residual or accepted filter changes the qualifying-row count and must
		// remain on the normal scan path.
		if strings.TrimSpace(request.Filter) == "" && residual == "" && capabilities.Supports(CapabilityRowCount) {
			result.RowCountAccepted = true
		} else {
			if !capabilities.Supports(CapabilityRowCount) {
				result.addFallback(FallbackRowCountUnsupported)
			} else {
				result.addFallback(FallbackRowCountUnavailable)
			}
		}
	}
	if request.JoinKeySet != nil {
		result.JoinKeySet = request.JoinKeySet
		if request.Context != nil && request.Context.Err() != nil {
			// Keep the whole request rejected when cancellation wins the race
			// with negotiation; callers must not start connector work.
		} else if !capabilities.Supports(CapabilityJoinKeyCollection) {
			result.addFallback(FallbackJoinKeyUnsupported)
		} else if strings.TrimSpace(request.JoinKeyColumn) == "" {
			result.addFallback(FallbackJoinKeyColumn)
		} else if reason := request.JoinKeySet.validate(); reason != "" {
			result.addFallback(reason)
		} else if request.SnapshotContext == nil || request.JoinKeySet.SnapshotContext != request.SnapshotContext {
			result.addFallback(FallbackSnapshotInvalid)
		} else {
			result.JoinKeyColumn = strings.TrimSpace(request.JoinKeyColumn)
			result.JoinKeySetAccepted = true
		}
	}
	if request.DynamicFilter != nil {
		result.DynamicFilterDomain = request.DynamicFilter
		if request.Context != nil && request.Context.Err() != nil {
			// Cancellation already classified above; do not accept a domain after
			// the caller has stopped waiting for it.
		} else if !capabilities.Supports(CapabilityDynamicFilterDomain) {
			result.addFallback(FallbackDynamicFilterUnsupported)
		} else if request.SnapshotContext == nil || request.DynamicFilter.SnapshotContext != request.SnapshotContext {
			result.addFallback(FallbackSnapshotInvalid)
		} else if err := request.DynamicFilter.Validate(); err != nil {
			result.addFallback(FallbackDynamicFilterUnsupported)
		} else if request.DynamicFilter.TypeIdentity != "" && !supportedDynamicFilterType(request.DynamicFilter.TypeIdentity) {
			result.addFallback(FallbackDynamicFilterUnsupported)
		} else if request.DynamicFilter.Representation == DynamicFilterUnknown {
			result.addFallback(FallbackDynamicFilterUnsupported)
		} else {
			result.DynamicFilterAccepted = true
			// Older connectors advertised only the domain bit. Preserve their
			// behavior while allowing new connectors to opt into each stage
			// independently with explicit capability bits.
			result.DynamicFilterSplitAccepted = capabilities.Supports(CapabilityDynamicFilterSplitEnumeration)
			result.DynamicFilterRowGroupAccepted = capabilities.Supports(CapabilityDynamicFilterRowGroup)
			if !capabilities.Supports(CapabilityDynamicFilterSplitEnumeration) && !capabilities.Supports(CapabilityDynamicFilterRowGroup) {
				result.DynamicFilterSplitAccepted = true
				result.DynamicFilterRowGroupAccepted = true
			} else {
				if !result.DynamicFilterSplitAccepted {
					result.addFallback(FallbackDynamicFilterSplitUnsupported)
				}
				if !result.DynamicFilterRowGroupAccepted {
					result.addFallback(FallbackDynamicFilterRowGroupUnsupported)
				}
			}
		}
	}
	return result
}

func supportedDynamicFilterType(typeIdentity string) bool {
	switch strings.ToLower(strings.TrimSpace(typeIdentity)) {
	case "int", "integer", "int64", "long", "bigint", "signed":
		return true
	default:
		return false
	}
}

// NegotiateValidated is the error-returning form used by execution seams that
// require a valid pinned context before opening a source reader.
func NegotiateValidated(capabilities CapabilitySet, request PushdownRequest) (NegotiatedPushdown, error) {
	if request.SnapshotContext == nil {
		return NegotiatedPushdown{}, fmt.Errorf("%w: missing pinned snapshot context", externalscan.ErrInvalidSplit)
	}
	if err := request.SnapshotContext.Validate(); err != nil {
		return NegotiatedPushdown{}, err
	}
	return Negotiate(capabilities, request), nil
}

func (n *NegotiatedPushdown) addFallback(reason FallbackReason) {
	if reason == "" {
		return
	}
	for _, existing := range n.FallbackReasons {
		if existing == reason {
			return
		}
	}
	n.FallbackReasons = append(n.FallbackReasons, reason)
	if n.FallbackReason == "" {
		n.FallbackReason = reason
	}
}

func negotiateFilter(capabilities CapabilitySet, filter string) (accepted, residual string, reason FallbackReason) {
	filter = normalizeFilterExpression(filter)
	filter = strings.TrimSpace(filter)
	if filter == "" {
		return "", "", ""
	}
	if !capabilities.Supports(CapabilityFilter) {
		return "", filter, FallbackFilterUnsupported
	}
	// A connector that advertises CapabilityFilter without narrowing its
	// operation list retains the original V1 all-or-nothing behavior.
	if len(capabilities.FilterOperations) == 0 {
		return filter, "", ""
	}
	if containsTopLevelKeyword(filter, "OR") {
		return "", filter, FallbackFilterUnsupported
	}
	conjuncts := splitTopLevelConjunction(filter)
	if len(conjuncts) == 0 {
		return "", filter, FallbackFilterUnsupported
	}
	acceptedParts := make([]string, 0, len(conjuncts))
	residualParts := make([]string, 0, len(conjuncts))
	for _, conjunct := range conjuncts {
		operation, ok := classifyFilterOperation(conjunct)
		if ok && capabilities.SupportsFilterOperation(operation) {
			acceptedParts = append(acceptedParts, strings.TrimSpace(conjunct))
		} else {
			residualParts = append(residualParts, strings.TrimSpace(conjunct))
		}
	}
	accepted = strings.Join(acceptedParts, " AND ")
	residual = strings.Join(residualParts, " AND ")
	switch {
	case accepted != "" && residual != "":
		reason = FallbackPartialFilter
	case accepted == "" && residual != "":
		reason = FallbackFilterUnsupported
	}
	return accepted, residual, reason
}

// normalizeFilterExpression accepts the compact expression text emitted by
// TiDB's planner StringWithCtx (for example
// `[ge(analytics.orders.id, 50000)]`) and converts the safe comparison forms
// into the connector-neutral SQL-shaped vocabulary used by negotiation. Other
// expression forms remain untouched and therefore stay residual.
func normalizeFilterExpression(filter string) string {
	filter = strings.TrimSpace(filter)
	if len(filter) < 2 || filter[0] != '[' || filter[len(filter)-1] != ']' {
		return filter
	}
	body := strings.TrimSpace(filter[1 : len(filter)-1])
	if body == "" {
		return ""
	}
	var parts []string
	for offset := 0; offset < len(body); {
		for offset < len(body) && (body[offset] == ' ' || body[offset] == '\t') {
			offset++
		}
		if offset >= len(body) {
			break
		}
		open := strings.IndexByte(body[offset:], '(')
		if open < 1 {
			return filter
		}
		open += offset
		depth := 0
		close := -1
		for index := open; index < len(body); index++ {
			switch body[index] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					close = index
				}
			}
			if close >= 0 {
				break
			}
		}
		if close < 0 {
			return filter
		}
		name := strings.ToLower(strings.TrimSpace(body[offset:open]))
		args := splitFunctionArgs(body[open+1 : close])
		if len(args) == 0 {
			return filter
		}
		var normalized string
		switch name {
		case "eq", "equal":
			if len(args) == 2 {
				normalized = args[0] + " = " + args[1]
			}
		case "ne", "neq", "not_equal":
			if len(args) == 2 {
				normalized = args[0] + " <> " + args[1]
			}
		case "lt", "less":
			if len(args) == 2 {
				normalized = args[0] + " < " + args[1]
			}
		case "le", "less_equal":
			if len(args) == 2 {
				normalized = args[0] + " <= " + args[1]
			}
		case "gt", "greater":
			if len(args) == 2 {
				normalized = args[0] + " > " + args[1]
			}
		case "ge", "greater_equal":
			if len(args) == 2 {
				normalized = args[0] + " >= " + args[1]
			}
		case "isnull", "is_null":
			if len(args) == 1 {
				normalized = args[0] + " IS NULL"
			}
		case "isnotnull", "is_not_null":
			if len(args) == 1 {
				normalized = args[0] + " IS NOT NULL"
			}
		}
		if normalized == "" {
			return filter
		}
		parts = append(parts, normalized)
		offset = close + 1
	}
	return strings.Join(parts, " AND ")
}

func splitFunctionArgs(value string) []string {
	var result []string
	start, depth := 0, 0
	quote := byte(0)
	for index := 0; index < len(value); index++ {
		switch value[index] {
		case '\'', '"':
			if quote == 0 {
				quote = value[index]
			} else if quote == value[index] {
				quote = 0
			}
		case '(':
			if quote == 0 {
				depth++
			}
		case ')':
			if quote == 0 && depth > 0 {
				depth--
			}
		case ',':
			if quote == 0 && depth == 0 {
				result = append(result, strings.TrimSpace(value[start:index]))
				start = index + 1
			}
		}
	}
	result = append(result, strings.TrimSpace(value[start:]))
	return result
}

func classifyFilterOperation(expression string) (FilterOperation, bool) {
	expression = strings.TrimSpace(expression)
	for hasWrappingParentheses(expression) {
		expression = strings.TrimSpace(expression[1 : len(expression)-1])
	}
	upper := strings.ToUpper(expression)
	// Function calls, casts, collations, and other grammar forms are not part
	// of the initial safe subset. Keeping them residual avoids semantic drift.
	for _, unsupported := range []string{"(", ")", " COLLATE ", " CAST ", "CONVERT(", " LIKE ", " BETWEEN ", " IN ", " REGEXP "} {
		if strings.Contains(upper, unsupported) {
			return "", false
		}
	}
	switch {
	case strings.HasSuffix(upper, " IS NOT NULL"):
		return FilterIsNotNull, true
	case strings.HasSuffix(upper, " IS NULL"):
		return FilterIsNull, true
	}
	operators := []struct {
		token string
		op    FilterOperation
	}{
		{"<=", FilterLessEqual}, {">=", FilterGreaterEqual}, {"!=", FilterNotEqual}, {"<>", FilterNotEqual},
		{"=", FilterEqual}, {"<", FilterLess}, {">", FilterGreater},
	}
	for _, candidate := range operators {
		if strings.Contains(expression, candidate.token) {
			return candidate.op, true
		}
	}
	return "", false
}

func splitTopLevelConjunction(expression string) []string {
	parts := make([]string, 0, 2)
	start, depth := 0, 0
	quote := rune(0)
	for i, r := range expression {
		if quote != 0 {
			if r == quote {
				quote = 0
			}
			continue
		}
		switch r {
		case '\'', '"':
			quote = r
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && keywordAt(expression, i, "AND") {
			parts = append(parts, strings.TrimSpace(expression[start:i]))
			start = i + len("AND")
		}
	}
	if start == 0 {
		return []string{strings.TrimSpace(expression)}
	}
	parts = append(parts, strings.TrimSpace(expression[start:]))
	return parts
}

func containsTopLevelKeyword(expression, keyword string) bool {
	depth := 0
	quote := rune(0)
	for i, r := range expression {
		if quote != 0 {
			if r == quote {
				quote = 0
			}
			continue
		}
		switch r {
		case '\'', '"':
			quote = r
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && keywordAt(expression, i, keyword) {
			return true
		}
	}
	return false
}

func keywordAt(expression string, index int, keyword string) bool {
	if index+len(keyword) > len(expression) || !strings.EqualFold(expression[index:index+len(keyword)], keyword) {
		return false
	}
	if index > 0 && (unicode.IsLetter(rune(expression[index-1])) || unicode.IsDigit(rune(expression[index-1])) || expression[index-1] == '_') {
		return false
	}
	if index+len(keyword) < len(expression) && (unicode.IsLetter(rune(expression[index+len(keyword)])) || unicode.IsDigit(rune(expression[index+len(keyword)])) || expression[index+len(keyword)] == '_') {
		return false
	}
	return true
}

func hasWrappingParentheses(expression string) bool {
	if len(expression) < 2 || expression[0] != '(' || expression[len(expression)-1] != ')' {
		return false
	}
	depth := 0
	quote := byte(0)
	for i := 0; i < len(expression); i++ {
		c := expression[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		switch c {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(expression)-1 {
				return false
			}
		}
	}
	return depth == 0
}
