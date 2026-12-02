// Package migrations embeds the SQL schema so the binary can migrate the
// database on startup without shipping loose files.
package migrations

import "embed"

// FS holds every *.sql migration. Files are applied in lexical order, so they
// are named with a zero-padded sequence number.
//
//go:embed *.sql
var FS embed.FS
