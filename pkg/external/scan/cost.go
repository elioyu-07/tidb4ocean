package scan

import "time"

// CostCalibration contains rates measured from one completed external scan.
// Rates are intentionally optional: a connector may omit a phase or report a
// zero-byte/zero-row result, in which case callers must keep the corresponding
// input unknown instead of inventing a constant.
type CostCalibration struct {
	Rows              int64
	Bytes             int64
	RemoteRequests    int64
	DecodeNanosPerRow float64
	ReadNanosPerByte  float64
	ReadNanosPerReq   float64
	ManifestNanos     float64
	FooterNanos       float64
}

// Calibrate derives observed source costs from runtime diagnostics. The bool
// is false when no usable phase/counter pair exists, so stale or incomplete
// diagnostics cannot silently influence planning.
func (d ScanDiagnostic) Calibrate() (CostCalibration, bool) {
	calibration := CostCalibration{
		Rows:           d.Rows,
		Bytes:          d.Bytes,
		RemoteRequests: d.RemoteRequests,
	}
	usable := false
	if d.Rows > 0 {
		if decode := d.PhaseTimings["decode"]; decode > 0 {
			calibration.DecodeNanosPerRow = float64(decode) / float64(d.Rows)
			usable = true
		}
	}
	if d.Bytes > 0 {
		if read := d.PhaseTimings["read"]; read > 0 {
			calibration.ReadNanosPerByte = float64(read) / float64(d.Bytes)
			usable = true
		}
	}
	if d.RemoteRequests > 0 {
		if read := d.PhaseTimings["read"]; read > 0 {
			calibration.ReadNanosPerReq = float64(read) / float64(d.RemoteRequests)
			usable = true
		}
	}
	if manifest := d.PhaseTimings["manifest"]; manifest > 0 {
		calibration.ManifestNanos = float64(manifest)
		usable = true
	}
	if footer := d.PhaseTimings["footer"]; footer > 0 {
		calibration.FooterNanos = float64(footer)
		usable = true
	}
	return calibration, usable
}

// AddPhase is a small helper for tests and adapters that build diagnostics
// without a recorder. It keeps duration arithmetic in one place.
func (c *CostCalibration) AddPhase(name string, elapsed time.Duration) {
	if c == nil || elapsed <= 0 {
		return
	}
	switch name {
	case "decode":
		if c.Rows > 0 {
			c.DecodeNanosPerRow = float64(elapsed) / float64(c.Rows)
		}
	case "read":
		if c.Bytes > 0 {
			c.ReadNanosPerByte = float64(elapsed) / float64(c.Bytes)
		}
		if c.RemoteRequests > 0 {
			c.ReadNanosPerReq = float64(elapsed) / float64(c.RemoteRequests)
		}
	case "manifest":
		c.ManifestNanos = float64(elapsed)
	case "footer":
		c.FooterNanos = float64(elapsed)
	}
}
