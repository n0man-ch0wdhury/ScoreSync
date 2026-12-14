// Package api embeds the OpenAPI specification so the server can serve it
// at /openapi.yaml without depending on files at runtime.
package api

import _ "embed"

// OpenAPI is the OpenAPI 3.1 description of the REST API.
//
//go:embed openapi.yaml
var OpenAPI []byte
