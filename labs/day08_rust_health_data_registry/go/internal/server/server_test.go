package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/jtouley/sandbox/labs/day08_rust_health_data_registry/go/internal/core"
)

// The tests run the real Rust core over the lab's synthetic fixtures: TestMain builds a lake with the hdr CLI
// (refresh-from-fixture), the same way the Rust journey test does.
var engine *core.Engine

func TestMain(m *testing.M) {
	lab, _ := filepath.Abs("../../..")
	root := filepath.Join(lab, "crates/hdr-registry/tests/fixtures")
	bin := os.Getenv("HDR_BIN")
	if bin == "" {
		bin = filepath.Join(lab, "target/release/hdr")
	}
	lake, err := os.MkdirTemp("", "hdr-go-test-")
	if err != nil {
		panic(err)
	}
	for _, id := range []string{"cdc_nndss_weekly", "census_county_pop"} {
		cmd := exec.Command(bin, "refresh-from-fixture", "--root", root, "--lake", lake, "--dataset", id,
			"--file", filepath.Join(lab, "fixtures/lake_input", id+".ndjson"))
		if out, err := cmd.CombinedOutput(); err != nil {
			panic("building the test lake needs the hdr binary (make build): " + err.Error() + "\n" + string(out))
		}
	}
	engine, err = core.Open(root, lake)
	if err != nil {
		panic(err)
	}
	code := m.Run()
	engine.Close()
	_ = os.RemoveAll(lake)
	os.Exit(code)
}

func connect(t *testing.T, c Caller) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	st, ct := mcp.NewInMemoryTransports()
	if _, err := New(c).Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) (string, bool, any) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: protocol error %v", tool, err)
	}
	text := res.Content[0].(*mcp.TextContent).Text
	return text, res.IsError, res.Meta["code"]
}

func TestListsExactlyTheSixReadOnlyTools(t *testing.T) {
	cs := connect(t, engine)
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
		if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
			t.Errorf("%s is not marked read-only", tool.Name)
		}
	}
	if strings.Join(names, ",") != "describe_dataset,get_provenance,get_rate,get_series,list_sources,query_sql" {
		t.Fatalf("tools: %v", names)
	}
	if got := strings.Join(core.Tools(), ","); len(core.Tools()) != len(names) {
		t.Fatalf("the core answers %s", got)
	}
}

func TestSmokeJourneyNumbersAndProvenance(t *testing.T) {
	cs := connect(t, engine)
	text, isErr, _ := call(t, cs, "get_series", map[string]any{
		"condition": "Candida auris, clinical", "locations": []string{"Michigan", "Ohio"}, "year_start": 2024, "year_end": 2024})
	if isErr {
		t.Fatal(text)
	}
	var series struct {
		Rows []struct {
			Place string   `json:"place"`
			Value *float64 `json:"value"`
			Flag  *string  `json:"flag"`
		} `json:"rows"`
		Provenance []struct {
			RawSHA256   []string `json:"raw_sha256"`
			RetrievedAt string   `json:"retrieved_at"`
		} `json:"provenance"`
	}
	if err := json.Unmarshal([]byte(text), &series); err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, r := range series.Rows {
		switch strings.ToUpper(r.Place) {
		case "MICHIGAN":
			if r.Value == nil || *r.Value != 21 {
				t.Errorf("Michigan 2024: %v", r.Value)
			}
		case "OHIO":
			if r.Value != nil || r.Flag == nil || *r.Flag != "U" {
				t.Errorf("Ohio must keep its flag U and no value: %v %v", r.Value, r.Flag)
			}
		}
		found[strings.ToUpper(r.Place)] = true
	}
	if !found["MICHIGAN"] || !found["OHIO"] {
		t.Fatalf("rows: %s", text)
	}
	if len(series.Provenance) == 0 || len(series.Provenance[0].RawSHA256) == 0 || series.Provenance[0].RetrievedAt == "" {
		t.Fatalf("no provenance in %s", text)
	}

	rate, isErr, _ := call(t, cs, "get_rate", map[string]any{"condition": "Candida auris, clinical", "year": 2024, "locations": []string{"Michigan"}})
	if isErr || !strings.Contains(rate, "2.1") {
		t.Fatalf("rate: %s", rate)
	}
}

func TestRefusalsArePlainWords(t *testing.T) {
	cs := connect(t, engine)
	for _, c := range []struct {
		tool string
		args map[string]any
		code string
	}{
		{"get_series", map[string]any{}, "missing_argument"},
		{"get_rate", map[string]any{"condition": "Candida auris, clinical", "year": "next year"}, "bad_argument"},
		{"describe_dataset", map[string]any{"source_id": "no_such_source"}, ""},
		{"query_sql", map[string]any{"sql": "DROP TABLE cdc_nndss_weekly"}, "not_select"},
		{"query_sql", map[string]any{"sql": "SELECT * FROM read_csv('/etc/passwd')"}, ""},
	} {
		text, isErr, code := call(t, cs, c.tool, c.args)
		if !isErr {
			t.Errorf("%s %v: answered %s", c.tool, c.args, text)
			continue
		}
		if c.code != "" && code != c.code {
			t.Errorf("%s %v: code %v, want %s (%s)", c.tool, c.args, code, c.code, text)
		}
		for _, bad := range []string{"panic", "goroutine", "stack", "Error:", "error(", ".rs:", "unwrap"} {
			if strings.Contains(text, bad) {
				t.Errorf("%s: refusal is not plain words: %s", c.tool, text)
			}
		}
	}
}

type panicky struct{}

func (panicky) Call(string, json.RawMessage) (json.RawMessage, *core.Refusal) { panic("boom") }

func TestAPanicBecomesARefusal(t *testing.T) {
	text, isErr, code := call(t, connect(t, panicky{}), "list_sources", nil)
	if !isErr || code != "internal" || strings.Contains(text, "boom") {
		t.Fatalf("%v %v %s", isErr, code, text)
	}
}

func TestHTTPIsPostOnlyAndAnswers(t *testing.T) {
	srv := httptest.NewServer(HTTPHandler(New(engine)))
	defer srv.Close()
	if r, err := http.Get(srv.URL); err != nil || r.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %v %v", r, err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).
		Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: srv.URL, DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()
	text, isErr, _ := call(t, cs, "list_sources", nil)
	if isErr || !strings.Contains(text, "cdc_nndss_weekly") {
		t.Fatalf("%s", text)
	}
	big := strings.Repeat("x", MaxBody+1)
	resp, err := http.Post(srv.URL, "application/json", strings.NewReader(big))
	if err != nil || resp.StatusCode < 400 {
		t.Fatalf("an oversized body was accepted: %v %v", resp, err)
	}
}
