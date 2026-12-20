// Package server is the MCP server: six read-only tools backed by the Rust core, each failure a plain-words
// refusal (a tool result with isError set), never a stack trace or a protocol error.
package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/jtouley/sandbox/labs/day08_rust_health_data_registry/go/internal/core"
)

// Caller is what the server needs from the core; core.Engine is the real one.
type Caller interface {
	Call(tool string, args json.RawMessage) (json.RawMessage, *core.Refusal)
}

// Version is the server's own version, shown to clients.
const Version = "0.1.0-dev"

const instructions = "Observed infectious disease data from public publishers (CDC, Census), for " +
	"clinician-researchers. Every answer carries its source, retrieval time and content hash. A dash or a " +
	"letter flag is the publisher's own mark and is never a zero. This is a development port: six tools only."

type spec struct {
	name, title, description string
	schema                   json.RawMessage
}

var specs = []spec{
	{"list_sources", "Loaded sources",
		"What's loaded: one row per source with its agency, years, places, how often it updates and its licence.",
		json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)},
	{"describe_dataset", "Describe a source",
		"A source explained: what one row is, its condition labels, what each column means, missing codes, " +
			"how many rows the loaded copy holds, caveats and licence.",
		json.RawMessage(`{"type":"object","properties":{"source_id":{"type":"string","description":"A source id from list_sources, e.g. cdc_nndss_weekly"}},"required":["source_id"]}`)},
	{"get_series", "Observed values over time",
		"Observed values for a condition (a label from describe_dataset, e.g. \"Candida auris, clinical\") in " +
			"places (e.g. [\"Michigan\", \"Ohio\"]), one row per place and year, each with its source and flag. " +
			"A running total is read at its latest week, never added up.",
		json.RawMessage(`{"type":"object","properties":{"condition":{"type":"string"},"locations":{"type":"array","items":{"type":"string"}},"year_start":{"type":"integer"},"year_end":{"type":"integer"},"source_id":{"type":"string"}},"required":["condition"]}`)},
	{"get_rate", "Crude rate per 100,000",
		"How common is it here? Cases / Census population per 100,000, with an exact Poisson 95% interval, " +
			"never age-standardised.",
		json.RawMessage(`{"type":"object","properties":{"condition":{"type":"string"},"year":{"type":"integer"},"locations":{"type":"array","items":{"type":"string"}}},"required":["condition","year"]}`)},
	{"get_provenance", "Where the numbers came from",
		"The exact URLs, when they were fetched, content hashes, row counts and how to cite the source.",
		json.RawMessage(`{"type":"object","properties":{"source_id":{"type":"string"}},"required":["source_id"]}`)},
	{"query_sql", "Read-only SQL (last resort)",
		"One read-only SELECT over one loaded source (tables are named by source id), for questions the other " +
			"tools don't cover. This port runs single-table queries only.",
		json.RawMessage(`{"type":"object","properties":{"sql":{"type":"string"}},"required":["sql"]}`)},
}

func refusal(r *core.Refusal) *mcp.CallToolResult {
	res := &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: r.Message}}}
	res.Meta = mcp.Meta{"code": r.Code}
	return res
}

// New builds the server over c.
func New(c Caller) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "health-data-registry-dev", Version: Version},
		&mcp.ServerOptions{Instructions: instructions})
	no := false
	for _, sp := range specs {
		name := sp.name
		s.AddTool(&mcp.Tool{
			Name: name, Title: sp.title, Description: sp.description, InputSchema: sp.schema,
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &no, Title: sp.title},
		}, func(_ context.Context, req *mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
			defer func() {
				if recover() != nil {
					res, err = refusal(&core.Refusal{Code: "internal", Message: "Something went wrong while answering, so there is no answer. Try again, or ask a narrower question."}), nil
				}
			}()
			args := req.Params.Arguments
			if len(args) > 0 && !json.Valid(args) {
				return refusal(&core.Refusal{Code: "bad_request", Message: "The question's details could not be read."}), nil
			}
			out, ref := c.Call(name, args)
			if ref != nil {
				return refusal(ref), nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(out)}}}, nil
		})
	}
	return s
}

// MaxBody caps a request body on the HTTP transport; a question is a few hundred bytes.
const MaxBody = 1 << 20

// HTTPHandler is the read-only Streamable HTTP endpoint: stateless, JSON responses, POST only, bodies capped. No
// request content is logged.
func HTTPHandler(s *mcp.Server) http.Handler {
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, Logger: slog.New(slog.DiscardHandler)})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "This server answers MCP requests sent with POST.", http.StatusMethodNotAllowed)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxBody)
		h.ServeHTTP(w, r)
	})
}

// HTTPServer wraps the handler with timeouts.
func HTTPServer(addr string, s *mcp.Server) *http.Server {
	return &http.Server{
		Addr: addr, Handler: HTTPHandler(s),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32 << 10,
	}
}
