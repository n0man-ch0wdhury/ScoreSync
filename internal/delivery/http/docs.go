package http

import (
	_ "embed"
	"net/http"
)

// Swagger UI for the embedded OpenAPI spec, served at /docs.
//
// The page loads a pinned swagger-ui-dist release from jsDelivr with
// Subresource Integrity hashes, so a tampered CDN file is refused by the
// browser. Only these routes relax the API's default `default-src 'none'`
// Content-Security-Policy, and even here inline scripts are not allowed
// (the bootstrap is a same-origin file). Disable with DOCS_ENABLED=false.

//go:embed docs/index.html
var docsIndex []byte

//go:embed docs/init.js
var docsInit []byte

const docsCSP = "default-src 'none'; " +
	"script-src 'self' https://cdn.jsdelivr.net; " +
	"style-src 'self' https://cdn.jsdelivr.net 'unsafe-inline'; " + // swagger-ui sets inline styles
	"img-src 'self' data:; " +
	"connect-src 'self'; " + // the spec and "Try it out" requests stay same-origin
	"frame-ancestors 'none'; base-uri 'none'; form-action 'self'"

func serveDocsPage(w http.ResponseWriter, _ *http.Request) {
	h := w.Header()
	h.Set("Content-Security-Policy", docsCSP)
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "public, max-age=300")
	_, _ = w.Write(docsIndex)
}

func serveDocsInit(w http.ResponseWriter, _ *http.Request) {
	h := w.Header()
	h.Set("Content-Type", "text/javascript; charset=utf-8")
	h.Set("Cache-Control", "public, max-age=300")
	_, _ = w.Write(docsInit)
}
