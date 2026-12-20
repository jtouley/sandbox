package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"coffeeapi/internal/marts"
)

func ptr[T any](v T) *T { return &v }

func store() *marts.Store {
	return marts.New(
		[]marts.Roaster{{RoasterID: "r.example", Adapter: "shopify", Runs: 2, LastRun: "2026-12-14", Products: 3, Coffees: 2}},
		[]marts.Coffee{
			{CoffeeID: "r.example:1", RoasterID: "r.example", Title: "Ethiopia Guji", IsCurrent: true, OriginCountry: ptr("Ethiopia"),
				Process: ptr("natural"), Bags: []marts.Bag{{VariantID: "10", PriceUSD: ptr(19.0)}}},
			{CoffeeID: "r.example:2", RoasterID: "r.example", Title: "Kenya AA", IsCurrent: false, OriginCountry: ptr("Kenya"),
				Bags: []marts.Bag{{VariantID: "20", PriceUSD: ptr(1500.0), Currency: ptr("ZAR")}}},
		},
		[]marts.PriceEvent{
			{CoffeeID: "r.example:1", RoasterID: "r.example", VariantID: "10", RunDate: "2026-12-07", Event: "new"},
			{CoffeeID: "r.example:1", RoasterID: "r.example", VariantID: "10", RunDate: "2026-12-14", Event: "price"},
			{CoffeeID: "r.example:2", RoasterID: "r.example", VariantID: "20", RunDate: "2026-12-14", Event: "removed"},
		},
	)
}

func get(t *testing.T, h http.Handler, method, url string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, url, nil))
	var body map[string]any
	if method != http.MethodHead {
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s %s: not JSON: %q", method, url, rec.Body.String())
		}
	}
	return rec.Code, body
}

func TestListsAndFilters(t *testing.T) {
	h := Handler(store())
	cases := []struct {
		url   string
		total int
	}{
		{"/api/roasters", 1},
		{"/api/coffees", 2},
		{"/api/coffees?origin=ethiopia", 1},
		{"/api/coffees?current=false", 1},
		{"/api/coffees?q=kenya", 1},
		{"/api/coffees?max_price=20", 1}, // the ZAR price is never read as USD
		{"/api/coffees?process=natural&roaster=r.example", 1},
		{"/api/price-events", 3},
		{"/api/price-events?event=price", 1},
		{"/api/price-events?since=2026-12-14", 2},
		{"/api/price-events?coffee=r.example:2", 1},
	}
	for _, c := range cases {
		code, body := get(t, h, http.MethodGet, c.url)
		if code != http.StatusOK || int(body["total"].(float64)) != c.total {
			t.Errorf("%s: %d total=%v, want 200 total=%d", c.url, code, body["total"], c.total)
		}
	}
}

func TestOneAndMissing(t *testing.T) {
	h := Handler(store())
	if code, body := get(t, h, http.MethodGet, "/api/coffees/r.example:1"); code != 200 || body["title"] != "Ethiopia Guji" {
		t.Errorf("coffee: %d %v", code, body)
	}
	if code, _ := get(t, h, http.MethodGet, "/api/coffees/nope"); code != 404 {
		t.Errorf("missing coffee: %d", code)
	}
	if code, _ := get(t, h, http.MethodGet, "/api/roasters/r.example"); code != 200 {
		t.Errorf("roaster: %d", code)
	}
	if code, _ := get(t, h, http.MethodGet, "/elsewhere"); code != 404 {
		t.Errorf("unknown path: %d", code)
	}
}

func TestPagingAndBadParams(t *testing.T) {
	h := Handler(store())
	code, body := get(t, h, http.MethodGet, "/api/price-events?limit=2&offset=2")
	if code != 200 || len(body["items"].([]any)) != 1 || int(body["total"].(float64)) != 3 {
		t.Errorf("paging: %d %v", code, body)
	}
	if _, body := get(t, h, http.MethodGet, "/api/price-events?offset=99"); len(body["items"].([]any)) != 0 {
		t.Errorf("past the end: %v", body)
	}
	for _, u := range []string{"/api/coffees?limit=0", "/api/coffees?limit=501", "/api/coffees?offset=-1", "/api/coffees?current=maybe",
		"/api/coffees?max_price=cheap", "/api/price-events?event=deleted", "/api/price-events?since=yesterday"} {
		if code, _ := get(t, h, http.MethodGet, u); code != 400 {
			t.Errorf("%s: %d, want 400", u, code)
		}
	}
}

func TestReadOnly(t *testing.T) {
	h := Handler(store())
	for _, m := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		code, _ := get(t, h, m, "/api/coffees")
		if code != http.StatusMethodNotAllowed {
			t.Errorf("%s: %d, want 405", m, code)
		}
	}
	if code, _ := get(t, h, http.MethodHead, "/api/coffees"); code != 200 {
		t.Errorf("HEAD: %d", code)
	}
}

func TestServesOverHTTP(t *testing.T) {
	srv := httptest.NewServer(Handler(store()))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Errorf("healthz: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
}
