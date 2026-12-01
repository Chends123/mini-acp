package apiserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/Chends123/mini-acp/internal/domain"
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

func decodeStrictJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	if r.Body == nil {
		return fmt.Errorf("%w: request body is required", domain.ErrInvalidInput)
	}
	limited := http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return maxErr
		}
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("%w: request body must not be empty", domain.ErrInvalidInput)
		}
		if errors.Is(err, domain.ErrInvalidInput) {
			return err
		}
		return fmt.Errorf("%w: invalid JSON body: %w", domain.ErrInvalidInput, err)
	}

	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return maxErr
		}
		return fmt.Errorf("%w: request body must contain a single JSON object without trailing data", domain.ErrInvalidInput)
	}
	return nil
}
