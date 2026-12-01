// Package migrations embeds the authoritative PostgreSQL schema migrations.
package migrations

import "embed"

// FS holds all embedded SQL migration files.
//
//go:embed *.sql
var FS embed.FS
