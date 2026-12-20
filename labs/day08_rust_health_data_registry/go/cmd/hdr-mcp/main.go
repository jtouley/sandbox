// Command hdr-mcp is the development MCP server: stdio by default, read-only Streamable HTTP with -http.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/jtouley/sandbox/labs/day08_rust_health_data_registry/go/internal/core"
	"github.com/jtouley/sandbox/labs/day08_rust_health_data_registry/go/internal/server"
)

func main() {
	root := flag.String("root", "", "folder holding catalog/, contracts/ and semantic/")
	lake := flag.String("lake", "", "the local lake folder (read-only)")
	addr := flag.String("http", "", "serve Streamable HTTP on this address (e.g. 127.0.0.1:8765) instead of stdio")
	flag.Parse()
	if *root == "" || *lake == "" {
		fmt.Fprintln(os.Stderr, "Give -root and -lake.")
		os.Exit(2)
	}
	start := time.Now()
	engine, err := core.Open(*root, *lake)
	if err != nil {
		fmt.Fprintln(os.Stderr, err.Error())
		os.Exit(1)
	}
	defer engine.Close()
	s := server.New(engine)
	log.SetFlags(0)
	log.Printf("ready in %s", time.Since(start).Round(time.Millisecond))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *addr == "" {
		if err := s.Run(ctx, &mcp.StdioTransport{}); err != nil && ctx.Err() == nil {
			log.Fatal(err)
		}
		return
	}
	srv := server.HTTPServer(*addr, s)
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	log.Printf("serving Streamable HTTP on %s", *addr)
	if err := srv.ListenAndServe(); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
