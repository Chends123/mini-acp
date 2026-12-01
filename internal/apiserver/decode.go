package apiserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"

	"github.com/Chends123/mini-acp/internal/domain"
)

const maxJSONDepth = 32

var (
	errUnsupportedMediaType = errors.New("unsupported media type")

	createTaskAllowedKeys = map[string]struct{}{
		"name":             {},
		"gpu_count":        {},
		"flavor":           {},
		"priority":         {},
		"run_duration_sec": {},
	}

	updateNodeStateAllowedKeys = map[string]struct{}{
		"state": {},
	}
)

// optionalField distinguishes omitted fields from explicit JSON values and rejects
// explicit JSON null on non-nullable OpenAPI 3.0.3 fields.
type optionalField[T any] struct {
	Set   bool
	Value T
}

func (o *optionalField[T]) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return fmt.Errorf("%w: null is not allowed for non-nullable field", domain.ErrInvalidInput)
	}
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		return fmt.Errorf("%w: %w", domain.ErrInvalidInput, err)
	}
	o.Value = v
	o.Set = true
	return nil
}

type createTaskRequest struct {
	Name           optionalField[string]          `json:"name"`
	GPUCount       optionalField[domain.GPUCount] `json:"gpu_count"`
	Flavor         optionalField[string]          `json:"flavor"`
	Priority       optionalField[domain.Priority] `json:"priority"`
	RunDurationSec optionalField[int]             `json:"run_duration_sec"`
}

type updateNodeStateRequest struct {
	State optionalField[domain.NodeState] `json:"state"`
}

func decodeStrictJSON(
	w http.ResponseWriter,
	r *http.Request,
	maxBytes int64,
	allowedTopKeys map[string]struct{},
	dst any,
) error {
	if err := requireJSONContentType(r); err != nil {
		return err
	}
	if r.Body == nil {
		return fmt.Errorf("%w: request body is required", domain.ErrInvalidInput)
	}

	limited := http.MaxBytesReader(unwrapResponseWriter(w), r.Body, maxBytes)
	raw, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return maxErr
		}
		return fmt.Errorf("%w: read request body: %w", domain.ErrInvalidInput, err)
	}

	if len(bytes.TrimSpace(raw)) == 0 {
		return fmt.Errorf("%w: request body must not be empty", domain.ErrInvalidInput)
	}

	if err := validateStrictJSONObject(raw, allowedTopKeys); err != nil {
		return err
	}

	if err := json.Unmarshal(raw, dst); err != nil {
		if errors.Is(err, domain.ErrInvalidInput) {
			return err
		}
		return fmt.Errorf("%w: invalid JSON body: %w", domain.ErrInvalidInput, err)
	}
	return nil
}

func unwrapResponseWriter(w http.ResponseWriter) http.ResponseWriter {
	for {
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return w
		}
		next := u.Unwrap()
		if next == nil {
			return w
		}
		w = next
	}
}

func requireJSONContentType(r *http.Request) error {
	vals := r.Header.Values("Content-Type")
	if len(vals) != 1 {
		return fmt.Errorf("%w: Content-Type must be application/json", errUnsupportedMediaType)
	}
	mediaType, _, err := mime.ParseMediaType(vals[0])
	if err != nil || mediaType != "application/json" {
		return fmt.Errorf("%w: Content-Type must be application/json", errUnsupportedMediaType)
	}
	return nil
}

func validateStrictJSONObject(raw []byte, allowedTopKeys map[string]struct{}) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("%w: invalid JSON body: %w", domain.ErrInvalidInput, err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return fmt.Errorf("%w: request body must be a JSON object", domain.ErrInvalidInput)
	}
	if err := validateJSONObjectBody(dec, allowedTopKeys, 0); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: request body must contain a single JSON object without trailing data", domain.ErrInvalidInput)
	}
	return nil
}

func validateJSONObjectBody(dec *json.Decoder, allowedKeys map[string]struct{}, depth int) error {
	if depth > maxJSONDepth {
		return fmt.Errorf("%w: JSON nesting exceeds maximum depth", domain.ErrInvalidInput)
	}
	seen := make(map[string]struct{})
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("%w: invalid JSON object key: %w", domain.ErrInvalidInput, err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return fmt.Errorf("%w: expected string JSON object key", domain.ErrInvalidInput)
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("%w: duplicate JSON field %q", domain.ErrInvalidInput, key)
		}
		seen[key] = struct{}{}
		if allowedKeys != nil {
			if _, allowed := allowedKeys[key]; !allowed {
				return fmt.Errorf("%w: unknown JSON field %q", domain.ErrInvalidInput, key)
			}
		}
		if err := validateJSONValue(dec, depth+1); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("%w: invalid JSON object end: %w", domain.ErrInvalidInput, err)
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return fmt.Errorf("%w: expected closing '}'", domain.ErrInvalidInput)
	}
	return nil
}

func validateJSONValue(dec *json.Decoder, depth int) error {
	if depth > maxJSONDepth {
		return fmt.Errorf("%w: JSON nesting exceeds maximum depth", domain.ErrInvalidInput)
	}
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("%w: invalid JSON value: %w", domain.ErrInvalidInput, err)
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		return validateJSONObjectBody(dec, nil, depth)
	case '[':
		for dec.More() {
			if err := validateJSONValue(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("%w: invalid JSON array end: %w", domain.ErrInvalidInput, err)
		}
		if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
			return fmt.Errorf("%w: expected closing ']'", domain.ErrInvalidInput)
		}
		return nil
	default:
		return fmt.Errorf("%w: unexpected JSON delimiter %q", domain.ErrInvalidInput, delim)
	}
}
