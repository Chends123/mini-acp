// Package api embeds the authoritative OpenAPI specification for Mini-ACP.
package api

import _ "embed"

// OpenAPISpec contains the raw YAML bytes of api/openapi.yaml.
//
//go:embed openapi.yaml
var OpenAPISpec []byte
