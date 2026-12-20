package marts

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadsAnExport(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"roasters.json":     `[{"roaster_id":"r","adapter":"shopify","runs":1,"last_run":"2026-12-14","products":1,"coffees":1}]`,
		"coffees.json":      `[{"coffee_id":"r:1","roaster_id":"r","title":"T","url":"u","first_seen":"2026-12-14","last_seen":"2026-12-14","is_current":true,"origin_country":null,"process":null,"roast_level":null,"varietals":[],"tasting_notes":[],"is_decaf":null,"is_blend":null,"bags":[]}]`,
		"price_events.json": `[]`,
		"manifest.json":     `{"generated_at":"2026-12-20T00:00:00Z"}`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := s.Coffee("r:1"); !ok || c.Title != "T" || s.GeneratedAt == "" {
		t.Errorf("loaded %+v", s)
	}
	if _, err := Load(t.TempDir()); err == nil {
		t.Error("an empty folder loads")
	}
}
