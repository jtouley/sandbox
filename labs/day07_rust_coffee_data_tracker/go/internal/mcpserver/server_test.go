package mcpserver

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"coffeeapi/internal/marts"
)

func ptr[T any](v T) *T { return &v }

func TestToolsOverInMemoryTransport(t *testing.T) {
	s := marts.New(
		[]marts.Roaster{{RoasterID: "r.example", Adapter: "woocommerce", Runs: 1}},
		[]marts.Coffee{{CoffeeID: "r.example:1", RoasterID: "r.example", Title: "Peru Decaf", OriginCountry: ptr("Peru")}},
		[]marts.PriceEvent{{CoffeeID: "r.example:1", RoasterID: "r.example", VariantID: "1", RunDate: "2026-12-14", Event: "new"}},
	)
	ctx := context.Background()
	st, ct := mcp.NewInMemoryTransports()
	ss, err := New(s).Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	tools, err := cs.ListTools(ctx, nil)
	if err != nil || len(tools.Tools) != 3 {
		t.Fatalf("tools: %v %v", tools, err)
	}
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "search_coffees", Arguments: map[string]any{"origin": "peru"}})
	if err != nil || res.IsError {
		t.Fatalf("search: %v %v", res, err)
	}
	b, _ := json.Marshal(res.StructuredContent)
	var out CoffeesOut
	if err := json.Unmarshal(b, &out); err != nil || out.Total != 1 || out.Coffees[0].Title != "Peru Decaf" {
		t.Errorf("search_coffees: %s", b)
	}
	bad, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "price_events", Arguments: map[string]any{"event": "deleted"}})
	if err != nil || !bad.IsError {
		t.Errorf("a bad event should be a tool error: %v %v", bad, err)
	}
}
