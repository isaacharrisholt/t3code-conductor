// Package contracts holds T3 Code's wire contracts for every client version the gateway
// supports, as written by tools/dump-contracts.ts. They are derived from T3 Code's
// MIT-licensed packages/contracts (Copyright (c) T3 Tools Inc.).
package contracts

import (
	_ "embed"
	"encoding/json"
	"strings"
)

//go:embed methods.json
var methodsJSON []byte

type merged struct {
	Versions []struct {
		Tag string `json:"tag"`
	} `json:"versions"`
	Methods map[string]struct {
		Stream bool `json:"stream"`
	} `json:"methods"`
}

func load() merged {
	var m merged
	if err := json.Unmarshal(methodsJSON, &m); err != nil {
		panic("contracts/methods.json: " + err.Error())
	}
	return m
}

// Tag names the T3 Code versions the contracts come from.
func Tag() string {
	var tags []string
	for _, v := range load().Versions {
		tags = append(tags, v.Tag)
	}
	return strings.Join(tags, ", ")
}

// StreamMethods says, for every method any supported T3 Code version has, whether it streams.
func StreamMethods() map[string]bool {
	out := map[string]bool{}
	for name, m := range load().Methods {
		out[name] = m.Stream
	}
	return out
}
