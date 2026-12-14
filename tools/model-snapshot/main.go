// Command model-snapshot captures just the public fields needed for offline starts.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"

	"github.com/isaacharrisholt/t3code-conductor/internal/catalogue"
)

func main() {
	var sources catalogue.Sources
	if err := sources.Refresh(context.Background(), http.DefaultClient); err != nil {
		log.Fatal(err)
	}
	data, err := json.MarshalIndent(sources, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile("models.json", append(data, '\n'), 0644); err != nil {
		log.Fatal(err)
	}
}
