// Package api is the read-only HTTP JSON API over the marts: GET and HEAD only, bounded pages, no writes.
package api

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"

	"coffeeapi/internal/marts"
)

const (
	defaultLimit = 50
	maxLimit     = 500
)

var isoDate = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)

type page[T any] struct {
	Items  []T `json:"items"`
	Total  int `json:"total"`
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

type apiError struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func bad(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusBadRequest, apiError{msg})
}

func paged[T any](w http.ResponseWriter, r *http.Request, items []T) {
	limit, offset := defaultLimit, 0
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxLimit {
			bad(w, "limit: a number from 1 to 500")
			return
		}
		limit = n
	}
	if v := r.URL.Query().Get("offset"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			bad(w, "offset: a number from 0")
			return
		}
		offset = n
	}
	end := min(offset+limit, len(items))
	start := min(offset, len(items))
	writeJSON(w, http.StatusOK, page[T]{Items: items[start:end], Total: len(items), Limit: limit, Offset: offset})
}

func boolParam(r *http.Request, name string) (*bool, bool) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return nil, true
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return nil, false
	}
	return &b, true
}

// Handler serves the API over one loaded store.
func Handler(s *marts.Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "generated_at": s.GeneratedAt,
			"roasters": len(s.Roasters), "coffees": len(s.Coffees), "price_events": len(s.PriceEvents)})
	})
	mux.HandleFunc("GET /api/roasters", func(w http.ResponseWriter, r *http.Request) { paged(w, r, s.Roasters) })
	mux.HandleFunc("GET /api/roasters/{id}", func(w http.ResponseWriter, r *http.Request) {
		ro, ok := s.Roaster(r.PathValue("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, apiError{"no such roaster"})
			return
		}
		writeJSON(w, http.StatusOK, ro)
	})
	mux.HandleFunc("GET /api/coffees", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		current, ok := boolParam(r, "current")
		if !ok {
			bad(w, "current: true or false")
			return
		}
		cq := marts.CoffeeQuery{Roaster: q.Get("roaster"), Origin: q.Get("origin"), Process: q.Get("process"), Q: q.Get("q"), Current: current}
		if v := q.Get("max_price"); v != "" {
			p, err := strconv.ParseFloat(v, 64)
			if err != nil || p < 0 {
				bad(w, "max_price: a price in USD")
				return
			}
			cq.MaxPrice = &p
		}
		paged(w, r, s.FindCoffees(cq))
	})
	mux.HandleFunc("GET /api/coffees/{id}", func(w http.ResponseWriter, r *http.Request) {
		c, ok := s.Coffee(r.PathValue("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, apiError{"no such coffee"})
			return
		}
		writeJSON(w, http.StatusOK, c)
	})
	mux.HandleFunc("GET /api/price-events", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		eq := marts.EventQuery{Coffee: q.Get("coffee"), Roaster: q.Get("roaster"), Event: q.Get("event"), Since: q.Get("since")}
		if eq.Event != "" && !marts.Events[eq.Event] {
			bad(w, "event: new, relisted, price, availability or removed")
			return
		}
		if eq.Since != "" && !isoDate.MatchString(eq.Since) {
			bad(w, "since: a date, YYYY-MM-DD")
			return
		}
		paged(w, r, s.FindEvents(eq))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotFound, apiError{"not found"})
	})
	return readOnly(mux)
}

// readOnly refuses every method but GET and HEAD before routing: the API has nothing to change.
func readOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeJSON(w, http.StatusMethodNotAllowed, apiError{"read-only API"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
