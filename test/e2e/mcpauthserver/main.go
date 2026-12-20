/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

// Command mcpauthserver is a one-tool streamable HTTP MCP server for e2e tests. When
// AUTH_HEADER is set, it answers 401 to any request whose AUTH_HEADER value is not AUTH_VALUE,
// and logs "authorized" for each request that matches, so a test can tell which credential
// reached it.
package main

import (
	"context"
	"crypto/subtle"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func main() {
	header, want := os.Getenv("AUTH_HEADER"), os.Getenv("AUTH_VALUE")
	if header != "" && want == "" {
		log.Fatal("AUTH_VALUE is required with AUTH_HEADER")
	}
	s := server.NewMCPServer("mcpauthserver", "0.0.1", server.WithToolCapabilities(false))
	s.AddTool(mcp.NewTool("echo"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("echo"), nil
	})
	mcpHandler := server.NewStreamableHTTPServer(s, server.WithStateLess(true))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if header != "" {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get(header)), []byte(want)) != 1 {
				log.Printf("rejected %s %s", r.Method, r.URL.Path)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			log.Printf("authorized %s %s", r.Method, r.URL.Path)
		} else {
			log.Printf("served %s %s", r.Method, r.URL.Path)
		}
		mcpHandler.ServeHTTP(w, r)
	})
	srv := &http.Server{Addr: ":8080", Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
