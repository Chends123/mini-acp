package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultPriority is applied when a task submission omits priority.
	DefaultPriority Priority = PriorityNormal
	// DefaultRunDurationSec is applied when a task submission omits run_duration_sec.
	DefaultRunDurationSec = 30
	// MinRunDurationSec is the minimum permitted task run duration in seconds.
	MinRunDurationSec = 1
	// MaxRunDurationSec is the maximum permitted task run duration in seconds (24 hours).
	MaxRunDurationSec = 86400
	// MaxTaskNameLen is the maximum permitted character length for a trimmed task name.
	MaxTaskNameLen = 128
	// MaxIdempotencyKeyLen is the maximum character length for an Idempotency-Key header.
	MaxIdempotencyKeyLen = 128
	// MaxGPUCount bounds GPUCount to PostgreSQL INTEGER range.
	MaxGPUCount GPUCount = math.MaxInt32
)

// ParseIdempotencyKey validates an optional client Idempotency-Key header.
// An empty string indicates no idempotency key was supplied; whitespace-only or >128-rune keys are rejected.
func ParseIdempotencyKey(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if !isCleanUTF8Text(raw) {
		return "", fmt.Errorf("%w: idempotency_key contains invalid UTF-8 or NUL byte", ErrInvalidInput)
	}
	trimmed := strings.TrimSpace(raw)
	runeLen := utf8.RuneCountInString(trimmed)
	if runeLen == 0 || runeLen > MaxIdempotencyKeyLen {
		return "", fmt.Errorf("%w: idempotency_key length must be between 1 and %d", ErrInvalidInput, MaxIdempotencyKeyLen)
	}
	return trimmed, nil
}

// RawSubmissionInput captures boundary task submission fields where optional values may be omitted.
type RawSubmissionInput struct {
	Name           string
	GPUCount       GPUCount
	Flavor         string
	Priority       *Priority
	RunDurationSec *int
}

// SubmissionSpec represents a normalized task submission specification.
type SubmissionSpec struct {
	Name           string
	GPUCount       GPUCount
	Flavor         FlavorName
	Priority       Priority
	RunDurationSec int
}

// ParseSubmissionSpec applies default values for omitted optional fields, trims Name and Flavor,
// and validates the resulting SubmissionSpec at the ingress boundary.
func ParseSubmissionSpec(in RawSubmissionInput) (SubmissionSpec, error) {
	priority := DefaultPriority
	if in.Priority != nil {
		priority = *in.Priority
	}
	runDurationSec := DefaultRunDurationSec
	if in.RunDurationSec != nil {
		runDurationSec = *in.RunDurationSec
	}

	spec := SubmissionSpec{
		Name:           in.Name,
		GPUCount:       in.GPUCount,
		Flavor:         FlavorName(in.Flavor),
		Priority:       priority,
		RunDurationSec: runDurationSec,
	}.Normalize()

	if err := spec.Validate(); err != nil {
		return SubmissionSpec{}, err
	}
	return spec, nil
}

// Normalize returns a copy of s with leading and trailing whitespace trimmed from Name and Flavor.
func (s SubmissionSpec) Normalize() SubmissionSpec {
	s.Name = strings.TrimSpace(s.Name)
	s.Flavor = FlavorName(strings.TrimSpace(string(s.Flavor)))
	return s
}

// Validate checks that s satisfies all submission constraints.
// Name is evaluated after trimming leading and trailing whitespace.
func (s SubmissionSpec) Validate() error {
	if !isCleanUTF8Text(s.Name) || !isCleanUTF8Text(string(s.Flavor)) {
		return fmt.Errorf("%w: name and flavor must be valid UTF-8 without NUL bytes", ErrInvalidInput)
	}
	nameLen := utf8.RuneCountInString(strings.TrimSpace(s.Name))
	if nameLen == 0 || nameLen > MaxTaskNameLen {
		return fmt.Errorf("%w: name length must be between 1 and %d", ErrInvalidInput, MaxTaskNameLen)
	}
	if s.GPUCount <= 0 || s.GPUCount > MaxGPUCount {
		return fmt.Errorf("%w: gpu_count must be between 1 and %d", ErrInvalidInput, MaxGPUCount)
	}
	if !s.Priority.IsValid() {
		return fmt.Errorf("%w: priority must be 0, 1, or 2", ErrInvalidInput)
	}
	if s.RunDurationSec < MinRunDurationSec || s.RunDurationSec > MaxRunDurationSec {
		return fmt.Errorf(
			"%w: run_duration_sec must be between %d and %d",
			ErrInvalidInput,
			MinRunDurationSec,
			MaxRunDurationSec,
		)
	}
	return nil
}

type canonicalSubmissionPayload struct {
	Name           string     `json:"name"`
	GPUCount       GPUCount   `json:"gpu_count"`
	Flavor         FlavorName `json:"flavor"`
	Priority       Priority   `json:"priority"`
	RunDurationSec int        `json:"run_duration_sec"`
}

// ComputePayloadHash normalizes and validates spec, then computes a deterministic
// SHA-256 hex digest over its canonical JSON encoding so field delimiter collisions cannot occur.
func ComputePayloadHash(spec SubmissionSpec) (string, error) {
	norm := spec.Normalize()
	if err := norm.Validate(); err != nil {
		return "", err
	}

	encoded, err := json.Marshal(canonicalSubmissionPayload(norm))
	if err != nil {
		return "", fmt.Errorf("marshal canonical submission payload: %w", err)
	}

	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}
