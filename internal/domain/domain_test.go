package domain_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/Chends123/mini-acp/internal/domain"
)

func TestTaskIDLifecycleAndValidation(t *testing.T) {
	id := domain.NewTaskID()
	if !id.IsValid() {
		t.Fatalf("NewTaskID produced invalid id %q", id)
	}
	if string(id) != strings.ToLower(string(id)) {
		t.Fatalf("NewTaskID must be canonical lowercase, got %q", id)
	}

	// Uppercase UUID canonicalizes to lowercase.
	upper := strings.ToUpper(string(id))
	parsed, err := domain.ParseTaskID(upper)
	if err != nil {
		t.Fatalf("ParseTaskID(%q) unexpected error: %v", upper, err)
	}
	if parsed != id {
		t.Fatalf("expected canonical %q, got %q", id, parsed)
	}

	// Invalid inputs fail with ErrInvalidInput.
	invalidIDs := []string{
		"",
		"   ",
		"not-a-uuid",
		"00000000-0000-0000-0000-000000000000",
		"12345",
	}
	for _, raw := range invalidIDs {
		if _, err := domain.ParseTaskID(raw); !errors.Is(err, domain.ErrInvalidInput) {
			t.Errorf("ParseTaskID(%q) error = %v, want ErrInvalidInput", raw, err)
		}
	}

	// JSON round-trip and rejection of invalid JSON UUIDs.
	encoded, err := json.Marshal(id)
	if err != nil {
		t.Fatalf("json.Marshal(TaskID) error: %v", err)
	}
	var decoded domain.TaskID
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(TaskID) error: %v", err)
	}
	if decoded != id {
		t.Fatalf("JSON round-trip mismatch: got %q, want %q", decoded, id)
	}

	var bad domain.TaskID
	if err := json.Unmarshal([]byte(`"invalid-uuid"`), &bad); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("json.Unmarshal invalid TaskID error = %v, want ErrInvalidInput", err)
	}
	if err := json.Unmarshal([]byte(`123`), &bad); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("json.Unmarshal non-string TaskID error = %v, want ErrInvalidInput", err)
	}
	if id.String() != string(id) {
		t.Errorf("TaskID.String() = %q, want %q", id.String(), string(id))
	}

	// SQL driver Value / Scan round-trip.
	val, err := id.Value()
	if err != nil {
		t.Fatalf("TaskID.Value() error: %v", err)
	}
	var scanned domain.TaskID
	if err := scanned.Scan(val); err != nil {
		t.Fatalf("TaskID.Scan(string) error: %v", err)
	}
	if scanned != id {
		t.Fatalf("Scan(string) got %q, want %q", scanned, id)
	}

	var scannedBytes domain.TaskID
	if err := scannedBytes.Scan([]byte(upper)); err != nil {
		t.Fatalf("TaskID.Scan([]byte) error: %v", err)
	}
	if scannedBytes != id {
		t.Fatalf("Scan([]byte) got %q, want %q", scannedBytes, id)
	}

	u, err := id.UUID()
	if err != nil {
		t.Fatalf("TaskID.UUID() error: %v", err)
	}
	var scannedBinBytes domain.TaskID
	if err := scannedBinBytes.Scan(u[:]); err != nil {
		t.Fatalf("TaskID.Scan(16-byte []byte) error: %v", err)
	}
	if scannedBinBytes != id {
		t.Fatalf("Scan(16-byte []byte) got %q, want %q", scannedBinBytes, id)
	}

	var scannedRaw16 domain.TaskID
	if err := scannedRaw16.Scan([16]byte(u)); err != nil {
		t.Fatalf("TaskID.Scan([16]byte) error: %v", err)
	}
	if scannedRaw16 != id {
		t.Fatalf("Scan([16]byte) got %q, want %q", scannedRaw16, id)
	}

	var scannedInvalid domain.TaskID
	if err := scannedInvalid.Scan(12345); err == nil {
		t.Error("TaskID.Scan(int) expected error, got nil")
	}
	if err := scannedInvalid.Scan("not-a-uuid"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("TaskID.Scan(invalid string) error = %v, want ErrInvalidInput", err)
	}
	if _, err := domain.TaskID("bad").Value(); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("invalid TaskID.Value() error = %v, want ErrInvalidInput", err)
	}
}

func TestNodeIDParsing(t *testing.T) {
	nodeID, err := domain.ParseNodeID("  node-a  ")
	if err != nil {
		t.Fatalf("ParseNodeID unexpected error: %v", err)
	}
	if nodeID != "node-a" || nodeID.String() != "node-a" || !nodeID.IsValid() {
		t.Fatalf("unexpected NodeID %q", nodeID)
	}
	if _, err := domain.ParseNodeID("   "); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("ParseNodeID blank error = %v, want ErrInvalidInput", err)
	}
	if domain.NodeID("  ").IsValid() {
		t.Error("blank NodeID must not be valid")
	}
}

func TestFlavorMatches(t *testing.T) {
	tests := []struct {
		req  domain.FlavorName
		node domain.FlavorName
		want bool
	}{
		{req: "", node: "gpu-4x", want: true},
		{req: "", node: "", want: true},
		{req: "gpu-4x", node: "gpu-4x", want: true},
		{req: "gpu-4x", node: "gpu-8x", want: false},
		{req: "gpu-4x", node: "", want: false},
	}
	for _, tc := range tests {
		if got := tc.req.Matches(tc.node); got != tc.want {
			t.Errorf("FlavorName(%q).Matches(%q) = %v, want %v", tc.req, tc.node, got, tc.want)
		}
	}
}

func TestPriorityAndStatuses(t *testing.T) {
	for _, p := range []domain.Priority{domain.PriorityLow, domain.PriorityNormal, domain.PriorityHigh} {
		if !p.IsValid() {
			t.Errorf("expected priority %d to be valid", p)
		}
	}
	for _, p := range []domain.Priority{-1, 3, 99} {
		if p.IsValid() {
			t.Errorf("expected priority %d to be invalid", p)
		}
	}

	if domain.TaskQueued.IsTerminal() || domain.TaskRunning.IsTerminal() {
		t.Error("QUEUED and RUNNING must not be terminal")
	}
	for _, st := range []domain.TaskStatus{domain.TaskCompleted, domain.TaskCanceled, domain.TaskFailed} {
		if !st.IsValid() || !st.IsTerminal() {
			t.Errorf("expected status %q to be valid and terminal", st)
		}
	}
	if domain.TaskStatus("UNKNOWN").IsValid() || domain.TaskStatus("UNKNOWN").IsTerminal() {
		t.Error("UNKNOWN task status must be invalid and non-terminal")
	}

	for _, st := range []domain.AttemptStatus{
		domain.AttemptRunning,
		domain.AttemptCompleted,
		domain.AttemptCanceled,
		domain.AttemptEvicted,
	} {
		if !st.IsValid() {
			t.Errorf("expected attempt status %q to be valid", st)
		}
	}
	if domain.AttemptStatus("FAILED").IsValid() {
		t.Error("unexpected valid attempt status FAILED")
	}

	if !domain.AttemptNo(1).IsValid() || domain.AttemptNo(0).IsValid() || domain.AttemptNo(-1).IsValid() {
		t.Error("AttemptNo.IsValid() mismatch")
	}
}

func TestNodeStateAndEffectiveNodeState(t *testing.T) {
	if domain.NodeReady.Severity() >= domain.NodeCordoned.Severity() ||
		domain.NodeCordoned.Severity() >= domain.NodeDown.Severity() {
		t.Fatal("expected NodeReady < NodeCordoned < NodeDown severity ordering")
	}
	if domain.NodeState("BOGUS").IsValid() || domain.NodeState("BOGUS").Severity() >= 0 {
		t.Fatal("expected unknown NodeState to be invalid with negative severity")
	}

	ptr := func(s domain.NodeState) *domain.NodeState { return &s }

	tests := []struct {
		name  string
		admin *domain.NodeState
		k8s   domain.NodeState
		want  domain.NodeState
	}{
		{name: "nil admin keeps READY", admin: nil, k8s: domain.NodeReady, want: domain.NodeReady},
		{name: "nil admin keeps CORDONED", admin: nil, k8s: domain.NodeCordoned, want: domain.NodeCordoned},
		{name: "nil admin keeps DOWN", admin: nil, k8s: domain.NodeDown, want: domain.NodeDown},
		{name: "admin CORDONED overrides READY", admin: ptr(domain.NodeCordoned), k8s: domain.NodeReady, want: domain.NodeCordoned},
		{name: "k8s DOWN overrides admin CORDONED", admin: ptr(domain.NodeCordoned), k8s: domain.NodeDown, want: domain.NodeDown},
		{name: "admin DOWN overrides READY", admin: ptr(domain.NodeDown), k8s: domain.NodeReady, want: domain.NodeDown},
		{name: "admin DOWN overrides CORDONED", admin: ptr(domain.NodeDown), k8s: domain.NodeCordoned, want: domain.NodeDown},
		{name: "admin READY does not downgrade k8s CORDONED", admin: ptr(domain.NodeReady), k8s: domain.NodeCordoned, want: domain.NodeCordoned},
		{name: "invalid k8s fails closed to DOWN", admin: nil, k8s: domain.NodeState("BAD"), want: domain.NodeDown},
		{name: "invalid non-nil admin fails closed to DOWN", admin: ptr(domain.NodeState("BAD")), k8s: domain.NodeReady, want: domain.NodeDown},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := domain.EffectiveNodeState(tc.admin, tc.k8s); got != tc.want {
				t.Errorf("EffectiveNodeState(%v, %q) = %q, want %q", tc.admin, tc.k8s, got, tc.want)
			}
		})
	}
}

func TestParseSubmissionSpecAndValidation(t *testing.T) {
	// Defaults applied when optional pointers are nil.
	spec, err := domain.ParseSubmissionSpec(domain.RawSubmissionInput{
		Name:     "  train-llama  ",
		GPUCount: 4,
		Flavor:   " gpu-4x ",
	})
	if err != nil {
		t.Fatalf("ParseSubmissionSpec unexpected error: %v", err)
	}
	if spec.Name != "train-llama" {
		t.Errorf("Name = %q, want train-llama", spec.Name)
	}
	if spec.Flavor != "gpu-4x" {
		t.Errorf("Flavor = %q, want gpu-4x", spec.Flavor)
	}
	if spec.Priority != domain.PriorityNormal {
		t.Errorf("default Priority = %d, want %d", spec.Priority, domain.PriorityNormal)
	}
	if spec.RunDurationSec != domain.DefaultRunDurationSec {
		t.Errorf("default RunDurationSec = %d, want %d", spec.RunDurationSec, domain.DefaultRunDurationSec)
	}

	// Explicit PriorityLow (0) is preserved, not overwritten by default.
	low := domain.PriorityLow
	dur := 120
	specLow, err := domain.ParseSubmissionSpec(domain.RawSubmissionInput{
		Name:           "low-job",
		GPUCount:       1,
		Priority:       &low,
		RunDurationSec: &dur,
	})
	if err != nil {
		t.Fatalf("ParseSubmissionSpec explicit PriorityLow error: %v", err)
	}
	if specLow.Priority != domain.PriorityLow || specLow.RunDurationSec != 120 {
		t.Fatalf("got priority=%d dur=%d, want 0, 120", specLow.Priority, specLow.RunDurationSec)
	}

	invalidPrio := domain.Priority(9)
	zeroDur := 0
	hugeDur := 86401
	invalidCases := []struct {
		name string
		in   domain.RawSubmissionInput
	}{
		{name: "blank name", in: domain.RawSubmissionInput{Name: "   ", GPUCount: 1}},
		{name: "name too long", in: domain.RawSubmissionInput{Name: strings.Repeat("a", 129), GPUCount: 1}},
		{name: "zero gpu_count", in: domain.RawSubmissionInput{Name: "job", GPUCount: 0}},
		{name: "negative gpu_count", in: domain.RawSubmissionInput{Name: "job", GPUCount: -2}},
		{name: "invalid priority", in: domain.RawSubmissionInput{Name: "job", GPUCount: 1, Priority: &invalidPrio}},
		{name: "zero run_duration_sec", in: domain.RawSubmissionInput{Name: "job", GPUCount: 1, RunDurationSec: &zeroDur}},
		{name: "run_duration_sec above max", in: domain.RawSubmissionInput{Name: "job", GPUCount: 1, RunDurationSec: &hugeDur}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := domain.ParseSubmissionSpec(tc.in); !errors.Is(err, domain.ErrInvalidInput) {
				t.Errorf("ParseSubmissionSpec(%s) error = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}
}

func TestComputePayloadHashDeterministicAndCollisionFree(t *testing.T) {
	base := domain.SubmissionSpec{
		Name:           "train-job",
		GPUCount:       2,
		Flavor:         "gpu-4x",
		Priority:       domain.PriorityNormal,
		RunDurationSec: 30,
	}
	h1, err := domain.ComputePayloadHash(base)
	if err != nil {
		t.Fatalf("ComputePayloadHash error: %v", err)
	}
	if len(h1) != 64 {
		t.Fatalf("expected 64-char sha256 hex digest, got len %d (%q)", len(h1), h1)
	}

	// Whitespace-padded equivalent normalizes to the same hash.
	padded := base
	padded.Name = "  train-job  "
	padded.Flavor = " gpu-4x "
	h2, err := domain.ComputePayloadHash(padded)
	if err != nil {
		t.Fatalf("ComputePayloadHash padded error: %v", err)
	}
	if h1 != h2 {
		t.Fatalf("expected normalized payload hashes to match: %q vs %q", h1, h2)
	}

	// Delimiter collision attack: "a|b" + "c" MUST NOT collide with "a" + "b|c".
	a := domain.SubmissionSpec{Name: "a|b", GPUCount: 1, Flavor: "c", Priority: domain.PriorityNormal, RunDurationSec: 30}
	b := domain.SubmissionSpec{Name: "a", GPUCount: 1, Flavor: "b|c", Priority: domain.PriorityNormal, RunDurationSec: 30}
	ha, err := domain.ComputePayloadHash(a)
	if err != nil {
		t.Fatalf("hash a error: %v", err)
	}
	hb, err := domain.ComputePayloadHash(b)
	if err != nil {
		t.Fatalf("hash b error: %v", err)
	}
	if ha == hb {
		t.Fatalf("delimiter collision detected: %q == %q", ha, hb)
	}

	// Invalid spec fails hashing.
	if _, err := domain.ComputePayloadHash(domain.SubmissionSpec{}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("ComputePayloadHash invalid spec error = %v, want ErrInvalidInput", err)
	}
}

func TestFormatJobName(t *testing.T) {
	id, err := domain.ParseTaskID("550E8400-E29B-41D4-A716-446655440000")
	if err != nil {
		t.Fatalf("ParseTaskID error: %v", err)
	}

	name, err := domain.FormatJobName(id, 1)
	if err != nil {
		t.Fatalf("FormatJobName error: %v", err)
	}
	want := "job-550e8400e29b41d4a716446655440000-a1"
	if name != want {
		t.Fatalf("FormatJobName = %q, want %q", name, want)
	}
	if len(name) > 63 {
		t.Fatalf("job name exceeds 63 chars: len=%d", len(name))
	}

	// Attempt 12 produces expected suffix.
	name12, err := domain.FormatJobName(id, 12)
	if err != nil {
		t.Fatalf("FormatJobName attempt 12 error: %v", err)
	}
	if name12 != "job-550e8400e29b41d4a716446655440000-a12" {
		t.Fatalf("FormatJobName attempt 12 = %q", name12)
	}

	// Invalid inputs fail with ErrInvalidInput.
	if _, err := domain.FormatJobName("not-a-uuid", 1); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("invalid taskID error = %v, want ErrInvalidInput", err)
	}
	if _, err := domain.FormatJobName(id, 0); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("attempt 0 error = %v, want ErrInvalidInput", err)
	}
	if _, err := domain.FormatJobName(id, -3); !errors.Is(err, domain.ErrInvalidInput) {
		t.Errorf("negative attempt error = %v, want ErrInvalidInput", err)
	}

	// Verify RFC 1123 DNS label validation directly.
	if !domain.IsValidDNS1123Label(name) {
		t.Errorf("expected %q to be valid RFC 1123 DNS label", name)
	}
	for _, invalid := range []string{"", "-abc", "abc-", "ABC", "a_b", strings.Repeat("a", 64)} {
		if domain.IsValidDNS1123Label(invalid) {
			t.Errorf("expected %q to be invalid RFC 1123 DNS label", invalid)
		}
	}
}

func TestBoundaryHardeningRegressions(t *testing.T) {
	// Strict 36-char UUID parsing rejects surrounding punctuation accepted by lenient parsers.
	if _, err := domain.ParseTaskID("!00000000-0000-4000-8000-000000000001?"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected non-canonical bracketed UUID to fail with ErrInvalidInput, got %v", err)
	}
	if _, err := domain.TaskID("").MarshalJSON(); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected empty TaskID.MarshalJSON to fail with ErrInvalidInput, got %v", err)
	}

	// NodeID canonical trimmed validation and UTF-8 / NUL rejection.
	if domain.NodeID("  node-a  ").IsValid() {
		t.Fatal("untrimmed NodeID must not report IsValid() == true")
	}
	if _, err := domain.ParseNodeID("node\x00bad"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected NUL in NodeID to fail with ErrInvalidInput, got %v", err)
	}

	// NUL byte, invalid UTF-8, and > int32 GPUCount in submission.
	for _, bad := range []domain.RawSubmissionInput{
		{Name: "job\x00evil", GPUCount: 1},
		{Name: "job-\xff\xfe", GPUCount: 1},
		{Name: "job", GPUCount: 1, Flavor: "a100\x00"},
		{Name: "job", GPUCount: domain.MaxGPUCount + 1},
	} {
		if _, err := domain.ParseSubmissionSpec(bad); !errors.Is(err, domain.ErrInvalidInput) {
			t.Errorf("ParseSubmissionSpec(%+v) error = %v, want ErrInvalidInput", bad, err)
		}
	}

	// Idempotency-Key validation.
	if key, err := domain.ParseIdempotencyKey(""); err != nil || key != "" {
		t.Fatalf("empty Idempotency-Key should mean absent, got key=%q err=%v", key, err)
	}
	if key, err := domain.ParseIdempotencyKey("  req-123  "); err != nil || key != "req-123" {
		t.Fatalf("valid Idempotency-Key failed: key=%q err=%v", key, err)
	}
	for _, badKey := range []string{"   ", "bad\x00key", strings.Repeat("k", 129)} {
		if _, err := domain.ParseIdempotencyKey(badKey); !errors.Is(err, domain.ErrInvalidInput) {
			t.Errorf("ParseIdempotencyKey(%q) error = %v, want ErrInvalidInput", badKey, err)
		}
	}
}
