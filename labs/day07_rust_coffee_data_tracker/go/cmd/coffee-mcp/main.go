// coffee-mcp offers the marts `coffee weekly` exported as read-only MCP tools over stdio.
package main

import (
	"context"
	"flag"
	"log"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"coffeeapi/internal/marts"
	"coffeeapi/internal/mcpserver"
)

func main() {
	dir := flag.String("marts", "../data/marts", "the folder `coffee weekly` exported")
	flag.Parse()
	s, err := marts.Load(*dir)
	if err != nil {
		log.Fatal(err)
	}
	if err := mcpserver.New(s).Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		log.Fatal(err)
	}
}
