// Package migrations embeds the versioned SQL migrations so the binary is
// self-contained: `scoresync migrate up` needs no files on disk.
package migrations

import "embed"

// FS holds NNNN_name.up.sql / NNNN_name.down.sql pairs.
//
//go:embed *.sql
var FS embed.FS
