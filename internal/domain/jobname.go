package domain

import (
	"encoding/hex"
	"fmt"
)

// MaxDNS1123LabelLen is the maximum length of a Kubernetes RFC 1123 DNS label.
const MaxDNS1123LabelLen = 63

// FormatJobName formats a deterministic Kubernetes batch/v1 Job name
// (`job-<32-lowercase-hex>-a<attemptNo>`) and verifies RFC 1123 DNS label compliance.
func FormatJobName(taskID TaskID, attemptNo AttemptNo) (string, error) {
	u, err := taskID.UUID()
	if err != nil {
		return "", err
	}
	if !attemptNo.IsValid() {
		return "", fmt.Errorf("%w: attempt_no must be >= 1", ErrInvalidInput)
	}

	name := fmt.Sprintf("job-%s-a%d", hex.EncodeToString(u[:]), attemptNo)
	if len(name) > MaxDNS1123LabelLen || !IsValidDNS1123Label(name) {
		return "", fmt.Errorf("%w: formatted job name %q is not a valid RFC 1123 DNS label", ErrInvalidInput, name)
	}
	return name, nil
}

// IsValidDNS1123Label reports whether name is a valid Kubernetes RFC 1123 DNS label.
func IsValidDNS1123Label(name string) bool {
	if len(name) == 0 || len(name) > MaxDNS1123LabelLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		isHyphen := c == '-'
		if !isLower && !isDigit && !isHyphen {
			return false
		}
		if (i == 0 || i == len(name)-1) && isHyphen {
			return false
		}
	}
	return true
}
