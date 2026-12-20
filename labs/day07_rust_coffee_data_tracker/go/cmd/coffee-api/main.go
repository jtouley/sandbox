// coffee-api serves the marts `coffee weekly` exported as a read-only JSON API, on localhost by default.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"coffeeapi/internal/api"
	"coffeeapi/internal/marts"
)

func main() {
	dir := flag.String("marts", "../data/marts", "the folder `coffee weekly` exported")
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	flag.Parse()
	s, err := marts.Load(*dir)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.Handler(s),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	log.Printf("coffee-api: %d roasters, %d coffees, %d price events on http://%s", len(s.Roasters), len(s.Coffees), len(s.PriceEvents), *addr)
	log.Fatal(srv.ListenAndServe())
}
