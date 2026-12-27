package external

import (
	"errors"
	"strings"
	"sync"
)

var ErrDiagnosticSensitiveField = errors.New("sensitive field is not allowed in external diagnostics")

// DiagnosticSink stores only normalized, redacted fields suitable for EXPLAIN
// and runtime metrics. It rejects common secret-bearing field names up front.
type DiagnosticSink struct {
	mu     sync.RWMutex
	fields map[string]string
}

type DiagnosticSnapshot struct{ Fields map[string]string }

func NewDiagnosticSink() *DiagnosticSink { return &DiagnosticSink{fields: make(map[string]string)} }

func (s *DiagnosticSink) Set(key, value string) error {
	if s == nil {
		return ErrDiagnosticSensitiveField
	}
	key = strings.ToLower(strings.TrimSpace(key))
	for _, forbidden := range []string{"secret", "credential", "password", "token", "endpoint", "warehouse", "sql", "query"} {
		if strings.Contains(key, forbidden) {
			return ErrDiagnosticSensitiveField
		}
	}
	s.mu.Lock()
	s.fields[key] = value
	s.mu.Unlock()
	return nil
}

func (s *DiagnosticSink) Snapshot() DiagnosticSnapshot {
	if s == nil {
		return DiagnosticSnapshot{Fields: map[string]string{}}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	fields := make(map[string]string, len(s.fields))
	for key, value := range s.fields {
		fields[key] = value
	}
	return DiagnosticSnapshot{Fields: fields}
}

func (s DiagnosticSnapshot) String() string {
	var b strings.Builder
	for key, value := range s.Fields {
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(value)
		b.WriteByte(';')
	}
	return b.String()
}
