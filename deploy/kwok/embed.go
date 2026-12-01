// Package kwok embeds Mini-ACP's curated KWOK v0.8.0 Stage definitions and virtual GPU node manifests.
package kwok

import "embed"

// FS holds all embedded KWOK YAML manifests (stages and virtual GPU node inventories).
//
//go:embed *.yaml
var FS embed.FS
