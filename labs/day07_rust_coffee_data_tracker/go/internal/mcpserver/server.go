// Package mcpserver offers the marts as read-only MCP tools: list roasters, search coffees, read price events.
package mcpserver

import (
	"context"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"coffeeapi/internal/marts"
)

const maxItems = 200

type NoInput struct{}

type RoastersOut struct {
	Roasters []marts.Roaster `json:"roasters"`
}

type CoffeesIn struct {
	Roaster  string   `json:"roaster,omitempty" jsonschema:"only this roaster_id"`
	Origin   string   `json:"origin,omitempty" jsonschema:"origin country, any case"`
	Process  string   `json:"process,omitempty" jsonschema:"washed, natural, honey, anaerobic or other"`
	Q        string   `json:"q,omitempty" jsonschema:"words in the title"`
	Current  *bool    `json:"current,omitempty" jsonschema:"only coffees listed (or no longer listed) in the roaster's latest run"`
	MaxPrice *float64 `json:"max_price,omitempty" jsonschema:"a bag at or under this USD price"`
	Limit    int      `json:"limit,omitempty" jsonschema:"at most this many (default and maximum 200)"`
}

type CoffeesOut struct {
	Total   int            `json:"total"`
	Coffees []marts.Coffee `json:"coffees"`
}

type EventsIn struct {
	Coffee  string `json:"coffee,omitempty" jsonschema:"only this coffee_id"`
	Roaster string `json:"roaster,omitempty" jsonschema:"only this roaster_id"`
	Event   string `json:"event,omitempty" jsonschema:"new, relisted, price, availability or removed"`
	Since   string `json:"since,omitempty" jsonschema:"from this run date on (YYYY-MM-DD)"`
	Limit   int    `json:"limit,omitempty" jsonschema:"at most this many (default and maximum 200)"`
}

type EventsOut struct {
	Total  int                `json:"total"`
	Events []marts.PriceEvent `json:"events"`
}

func capped(limit int) int {
	if limit <= 0 || limit > maxItems {
		return maxItems
	}
	return limit
}

// New builds the server over one loaded store.
func New(s *marts.Store) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{Name: "coffee-marts", Version: "0.1.0"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "list_roasters", Description: "Every roaster in the export, with its last run and counts."},
		func(_ context.Context, _ *mcp.CallToolRequest, _ NoInput) (*mcp.CallToolResult, RoastersOut, error) {
			return nil, RoastersOut{Roasters: s.Roasters}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "search_coffees", Description: "Coffees by roaster, origin, process, title words, listing and price."},
		func(_ context.Context, _ *mcp.CallToolRequest, in CoffeesIn) (*mcp.CallToolResult, CoffeesOut, error) {
			found := s.FindCoffees(marts.CoffeeQuery{Roaster: in.Roaster, Origin: in.Origin, Process: in.Process, Q: in.Q,
				Current: in.Current, MaxPrice: in.MaxPrice})
			return nil, CoffeesOut{Total: len(found), Coffees: found[:min(len(found), capped(in.Limit))]}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "price_events", Description: "Price, availability, new, relisted and removed events per bag size."},
		func(_ context.Context, _ *mcp.CallToolRequest, in EventsIn) (*mcp.CallToolResult, EventsOut, error) {
			if in.Event != "" && !marts.Events[in.Event] {
				return nil, EventsOut{}, fmt.Errorf("event: new, relisted, price, availability or removed")
			}
			found := s.FindEvents(marts.EventQuery{Coffee: in.Coffee, Roaster: in.Roaster, Event: in.Event, Since: in.Since})
			return nil, EventsOut{Total: len(found), Events: found[:min(len(found), capped(in.Limit))]}, nil
		})
	return srv
}
