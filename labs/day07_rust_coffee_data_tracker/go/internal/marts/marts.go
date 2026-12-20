// Package marts loads the JSON marts `coffee weekly` exports (roasters, coffees, price events) and answers
// read-only queries over them. Nothing here writes.
package marts

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type Roaster struct {
	RoasterID string `json:"roaster_id"`
	Adapter   string `json:"adapter"`
	Runs      int    `json:"runs"`
	LastRun   string `json:"last_run"`
	Products  int    `json:"products"`
	Coffees   int    `json:"coffees"`
}

type Bag struct {
	VariantID string   `json:"variant_id"`
	Title     *string  `json:"title"`
	Grams     *int     `json:"grams"`
	PriceUSD  *float64 `json:"price_usd"`
	Currency  *string  `json:"currency"`
	Available *bool    `json:"available"`
}

type Coffee struct {
	CoffeeID      string   `json:"coffee_id"`
	RoasterID     string   `json:"roaster_id"`
	Title         string   `json:"title"`
	URL           string   `json:"url"`
	FirstSeen     string   `json:"first_seen"`
	LastSeen      string   `json:"last_seen"`
	IsCurrent     bool     `json:"is_current"`
	OriginCountry *string  `json:"origin_country"`
	Process       *string  `json:"process"`
	RoastLevel    *string  `json:"roast_level"`
	Varietals     []string `json:"varietals"`
	TastingNotes  []string `json:"tasting_notes"`
	IsDecaf       *bool    `json:"is_decaf"`
	IsBlend       *bool    `json:"is_blend"`
	Bags          []Bag    `json:"bags"`
}

type PriceEvent struct {
	CoffeeID     string   `json:"coffee_id"`
	RoasterID    string   `json:"roaster_id"`
	VariantID    string   `json:"variant_id"`
	RunDate      string   `json:"run_date"`
	Event        string   `json:"event"`
	PriceUSD     *float64 `json:"price_usd"`
	PrevPriceUSD *float64 `json:"prev_price_usd"`
	Available    *bool    `json:"available"`
	Grams        *int     `json:"grams"`
}

// Store holds one export, loaded once and never changed: safe to share between requests.
type Store struct {
	Roasters    []Roaster
	Coffees     []Coffee
	PriceEvents []PriceEvent
	GeneratedAt string
	byCoffee    map[string]int
	byRoaster   map[string]int
}

func readJSON(dir, name string, v any) error {
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return fmt.Errorf("marts: %w (run `coffee weekly` first)", err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("marts: %s: %w", name, err)
	}
	return nil
}

// Load reads an export folder.
func Load(dir string) (*Store, error) {
	s := &Store{}
	var manifest struct {
		GeneratedAt string `json:"generated_at"`
	}
	for _, f := range []struct {
		name string
		v    any
	}{{"roasters.json", &s.Roasters}, {"coffees.json", &s.Coffees}, {"price_events.json", &s.PriceEvents}, {"manifest.json", &manifest}} {
		if err := readJSON(dir, f.name, f.v); err != nil {
			return nil, err
		}
	}
	s.GeneratedAt = manifest.GeneratedAt
	s.index()
	return s, nil
}

func (s *Store) index() {
	s.byCoffee = make(map[string]int, len(s.Coffees))
	for i, c := range s.Coffees {
		s.byCoffee[c.CoffeeID] = i
	}
	s.byRoaster = make(map[string]int, len(s.Roasters))
	for i, r := range s.Roasters {
		s.byRoaster[r.RoasterID] = i
	}
}

// New builds a store from rows (tests).
func New(r []Roaster, c []Coffee, e []PriceEvent) *Store {
	s := &Store{Roasters: r, Coffees: c, PriceEvents: e}
	s.index()
	return s
}

func (s *Store) Roaster(id string) (Roaster, bool) {
	i, ok := s.byRoaster[id]
	if !ok {
		return Roaster{}, false
	}
	return s.Roasters[i], true
}

func (s *Store) Coffee(id string) (Coffee, bool) {
	i, ok := s.byCoffee[id]
	if !ok {
		return Coffee{}, false
	}
	return s.Coffees[i], true
}

// CoffeeQuery filters coffees; empty fields match everything.
type CoffeeQuery struct {
	Roaster  string
	Origin   string // case-insensitive country
	Process  string
	Q        string // case-insensitive substring of the title
	Current  *bool
	MaxPrice *float64 // any bag at or under this USD price
}

func (s *Store) FindCoffees(q CoffeeQuery) []Coffee {
	out := []Coffee{}
	for _, c := range s.Coffees {
		if q.Roaster != "" && c.RoasterID != q.Roaster {
			continue
		}
		if q.Origin != "" && (c.OriginCountry == nil || !strings.EqualFold(*c.OriginCountry, q.Origin)) {
			continue
		}
		if q.Process != "" && (c.Process == nil || !strings.EqualFold(*c.Process, q.Process)) {
			continue
		}
		if q.Q != "" && !strings.Contains(strings.ToLower(c.Title), strings.ToLower(q.Q)) {
			continue
		}
		if q.Current != nil && c.IsCurrent != *q.Current {
			continue
		}
		if q.MaxPrice != nil && !cheapEnough(c, *q.MaxPrice) {
			continue
		}
		out = append(out, c)
	}
	return out
}

func cheapEnough(c Coffee, max float64) bool {
	for _, b := range c.Bags {
		usd := b.Currency == nil || *b.Currency == "USD"
		if usd && b.PriceUSD != nil && *b.PriceUSD <= max {
			return true
		}
	}
	return false
}

// EventQuery filters price events; Since is an inclusive ISO date.
type EventQuery struct {
	Coffee  string
	Roaster string
	Event   string
	Since   string
}

var Events = map[string]bool{"new": true, "relisted": true, "price": true, "availability": true, "removed": true}

func (s *Store) FindEvents(q EventQuery) []PriceEvent {
	out := []PriceEvent{}
	for _, e := range s.PriceEvents {
		if (q.Coffee != "" && e.CoffeeID != q.Coffee) || (q.Roaster != "" && e.RoasterID != q.Roaster) ||
			(q.Event != "" && e.Event != q.Event) || (q.Since != "" && e.RunDate < q.Since) {
			continue
		}
		out = append(out, e)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].RunDate < out[j].RunDate })
	return out
}
