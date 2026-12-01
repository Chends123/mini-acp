// Package domain defines branded domain primitives, validation, canonical hashing,
// and deterministic naming helpers for Mini-ACP.
package domain

import "errors"

var (
	// ErrInvalidInput indicates malformed or out-of-range caller input (HTTP 400).
	ErrInvalidInput = errors.New("invalid input")
	// ErrInadmissible indicates a valid request that cannot fit any known cluster node (HTTP 422).
	ErrInadmissible = errors.New("inadmissible request")
	// ErrNotFound indicates a requested entity does not exist (HTTP 404).
	ErrNotFound = errors.New("not found")
	// ErrStateConflict indicates an invalid lifecycle transition from the current state (HTTP 409).
	ErrStateConflict = errors.New("state conflict")
	// ErrIdempotencyMismatch indicates an idempotency key was reused with a different payload (HTTP 409).
	ErrIdempotencyMismatch = errors.New("idempotency payload mismatch")
)
